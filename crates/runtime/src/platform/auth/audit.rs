//! Security audit query RPC (`Auth.Audit.Query`), post-commit audit emission,
//! and signed archive-and-compact retention for `trellis_platform.security_audit`.

use std::io::Write as _;
use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::Signer as _;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use sqlx::QueryBuilder;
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

use super::postgres::{
    issuer_key, timestamp, AuthError, PostgresAuthorizationStore, DEFAULT_TENANT_ID,
};
use super::rpc::{
    caller, requested_id, requested_tenant, resolve_operator_tenant_capability, rpc_error,
    PRINCIPAL_KINDS,
};

/// A denial has no authenticated actor and must survive the rollback of the
/// login transaction. Only include server-issued IDs and bounded reason codes.
pub(crate) async fn record_sign_in_failure(
    store: &PostgresAuthorizationStore,
    target: &str,
    method: &str,
    reason: &str,
    session: Option<&str>,
    attempted_principal: Option<&str>,
    provider: Option<&str>,
) {
    let now = crate::clock::unix_now();
    let request = crate::http_failure::current();
    let data = json!({
        "method": method,
        "reason": reason,
        "sessionId": session,
        "attemptedPrincipalId": attempted_principal,
        "providerId": provider,
        "requestId": request.as_ref().map(|request| &request.id),
    });
    let kind = "login.failed";
    let result = store
        .transaction(kind, |tx| {
            let data = data.clone();
            let tenant = store.tenant_id().to_owned();
            let target_id = target.to_owned();
            Box::pin(async move {
                let audit_id = IdKind::Audit.generate();
                super::queries::audit::insert_audit_entry(
                    tx.conn(),
                    &audit_id,
                    Some(&tenant),
                    None,
                    kind,
                    &target_id,
                    &data,
                    now,
                )
                .await?;
                tx.pending_audit.push(super::postgres::PendingAuditEvent {
                    audit_id,
                    actor_principal_id: None,
                    kind: kind.to_owned(),
                    target_id,
                    created_at: now,
                });
                Ok(())
            })
        })
        .await;
    if let Err(cause) = result {
        tracing::error!(error = %cause, method, reason, "could not audit a failed sign-in");
    }
}

/// Minimum retention floor for `security_audit` compaction (7 days) so
/// 24-hour enrollment refusal alerts and secret-reveal rate limits are never
/// cleared prematurely.
pub(crate) const MIN_AUDIT_RETENTION_SECONDS: i64 = 7 * 86_400;

const AUDIT_ARCHIVE_BATCH: i64 = 500;
const AUDIT_CAPABILITY: &str = "trellis.auth.v1:audit.read";
const AUDIT_ARCHIVE_SIGNATURE_DOMAIN: &[u8] = b"trellis.auth.audit_archive.v1\0";

/// Register `Auth.Audit.Query` on the Auth RPC provider.
pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    provider.register_audit_query(move |context, input| {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let operational = operational.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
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
            )
            .await
            .map_err(rpc_error)?;
            let tenant_filter = if explicit_tid || !target.is_system_admin {
                Some(target.tenant_id.as_str())
            } else {
                None
            };
            query_audit_filtered(&store, &actor, &input, tenant_filter)
                .await
                .map_err(rpc_error)
        }
    });
}

/// Emit a structured post-commit security audit event for real-time log/OTLP
/// pipelines. Call only after the enclosing PostgreSQL transaction has committed.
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

#[cfg(test)]
pub(crate) async fn query_audit(
    store: &PostgresAuthorizationStore,
    actor: &str,
    input: &AuthAuditQueryRequest,
) -> Result<AuthAuditQueryResponse, AuthError> {
    query_audit_filtered(store, actor, input, None).await
}

pub(crate) async fn query_audit_filtered(
    store: &PostgresAuthorizationStore,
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

    let mut conn = store.pool().acquire().await?;
    PostgresAuthorizationStore::require_capability(&mut conn, actor, AUDIT_CAPABILITY).await?;

    let mut qb: QueryBuilder<sqlx::Postgres> = QueryBuilder::new(
        "SELECT audit_id, actor_principal_id, kind, target_id, data_json, created_at, \
                COALESCE(tenant_id, 'default') \
         FROM trellis_platform.security_audit",
    );
    let mut has_where = false;
    let push_cond = |qb: &mut QueryBuilder<sqlx::Postgres>, has_where: &mut bool| {
        if *has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
            *has_where = true;
        }
    };

    if let Some(tid) = tenant_filter {
        push_cond(&mut qb, &mut has_where);
        // Keep the raw tenant key usable by the ordered index. Historical
        // rows with no owner are visible only in the default workspace.
        if tid == "default" {
            qb.push("(tenant_id = 'default' OR tenant_id IS NULL)");
        } else {
            qb.push("tenant_id = ").push_bind(tid);
        }
    }
    if let Some(ref actor_id) = actor_filter {
        push_cond(&mut qb, &mut has_where);
        qb.push("actor_principal_id = ").push_bind(actor_id);
    }
    if let Some(ref kind) = kind_filter {
        push_cond(&mut qb, &mut has_where);
        qb.push("kind = ").push_bind(kind);
    }
    if let Some(ref target) = target_filter {
        push_cond(&mut qb, &mut has_where);
        qb.push("target_id = ").push_bind(target);
    }
    if let Some(since) = since_ts {
        push_cond(&mut qb, &mut has_where);
        qb.push("created_at >= ").push_bind(since);
    }
    if let Some(until) = until_ts {
        push_cond(&mut qb, &mut has_where);
        qb.push("created_at <= ").push_bind(until);
    }
    if let Some(ref needle) = search_filter {
        let escaped = needle
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        let pattern = format!("%{escaped}%");
        push_cond(&mut qb, &mut has_where);
        qb.push("(lower(kind) LIKE ")
            .push_bind(pattern.clone())
            .push(" ESCAPE '\\' OR lower(target_id) LIKE ")
            .push_bind(pattern.clone())
            .push(" ESCAPE '\\' OR lower(COALESCE(actor_principal_id, '')) LIKE ")
            .push_bind(pattern.clone())
            .push(" ESCAPE '\\' OR lower(data_json::text) LIKE ")
            .push_bind(pattern)
            .push(" ESCAPE '\\')");
    }
    if let Some(ref cursor) = after {
        push_cond(&mut qb, &mut has_where);
        qb.push("(created_at < ")
            .push_bind(cursor.created_at)
            .push(" OR (created_at = ")
            .push_bind(cursor.created_at)
            .push(" AND audit_id < ")
            .push_bind(&cursor.audit_id)
            .push("))");
    }

    let fetch_limit = i64::from(limit) + 1;
    qb.push(" ORDER BY created_at DESC, audit_id DESC LIMIT ")
        .push_bind(fetch_limit);

    type AuditRow = (String, Option<String>, String, String, Value, i64, String);
    let rows: Vec<AuditRow> = qb.build_query_as().fetch_all(&mut *conn).await?;

    let has_more = rows.len() > limit as usize;
    let page_rows = if has_more {
        &rows[..limit as usize]
    } else {
        &rows[..]
    };

    let mut items = Vec::with_capacity(page_rows.len());
    for (audit_id, actor_id, kind, target_id, data, created_at, tenant_id) in page_rows {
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
            data: data.clone(),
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
}

/// Signed manifest accompanying each compacted `security_audit` archive stored in
/// `trellis_platform.security_audit_archives`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuditArchiveSignature {
    pub(crate) archive_id: String,
    pub(crate) installation_id: String,
    pub(crate) key_id: String,
    pub(crate) first_audit_id: String,
    pub(crate) last_audit_id: String,
    pub(crate) row_count: usize,
    pub(crate) sha256: String,
    pub(crate) archived_at: i64,
    pub(crate) signature: String,
}

/// Archive one batch of `trellis_platform.security_audit` rows older than
/// `cutoff` into a signed gzipped NDJSON row in
/// `trellis_platform.security_audit_archives` and delete those exact rows
/// atomically in the same PostgreSQL transaction. Every archived NDJSON line
/// carries `tenantId` (`#270`).
pub(crate) async fn archive_and_compact_batch(
    store: &PostgresAuthorizationStore,
    now: i64,
    retention_seconds: i64,
) -> Result<Option<AuditArchiveSignature>, AuthError> {
    let effective_retention = retention_seconds.max(MIN_AUDIT_RETENTION_SECONDS);
    let cutoff = now.saturating_sub(effective_retention);

    store
        .transaction("audit.archive_and_compact", |tx| Box::pin(async move {
            type ArchiveRow = (
                String,
                Option<String>,
                Option<String>,
                String,
                String,
                Value,
                i64,
            );
            let rows: Vec<ArchiveRow> = sqlx::query_as(
                "SELECT audit_id, tenant_id, actor_principal_id, kind, target_id, data_json, created_at \
                 FROM trellis_platform.security_audit \
                 WHERE created_at <= $1 \
                 ORDER BY created_at ASC, audit_id ASC \
                 LIMIT $2 \
                 FOR UPDATE SKIP LOCKED",
            )
            .bind(cutoff)
            .bind(AUDIT_ARCHIVE_BATCH)
            .fetch_all(tx.conn())
            .await?;

            let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
                return Ok(None);
            };

            let first_id = first.0.clone();
            let last_id = last.0.clone();
            let first_created_at = first.6;
            let last_created_at = last.6;
            let batch_id = IdKind::Audit.generate();
            let archive_id = format!("audit-{first_id}-{last_id}-{batch_id}");

            // 1. Compress gzipped NDJSON (every line carries tenantId for #270).
            let mut compressed = Vec::new();
            {
                let mut encoder = GzEncoder::new(&mut compressed, Compression::default());
                for (audit_id, tenant_id, actor_id, kind, target_id, data, created_at) in &rows {
                    let line = serde_json::to_string(&json!({
                        "auditId": audit_id,
                        "tenantId": tenant_id.as_deref().unwrap_or(DEFAULT_TENANT_ID),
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

            // 2. Sign canonical archive metadata with the active Auth Ed25519 issuer key.
            let signing_key = store.current_signer(tx.conn()).await?;
            let key_id = issuer_key(&signing_key).key_id;
            let unsigned = json!({
                "archiveId": archive_id,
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

            let row_count = i64::try_from(rows.len()).map_err(|_| AuthError::Unavailable)?;

            // 3. Persist archive and delete archived rows atomically.
            sqlx::query(
                "INSERT INTO trellis_platform.security_audit_archives \
                 (archive_id, first_audit_id, last_audit_id, first_created_at, last_created_at, \
                  row_count, issuer_key_id, signature, ndjson_gzip, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(&archive_id)
            .bind(&first_id)
            .bind(&last_id)
            .bind(first_created_at)
            .bind(last_created_at)
            .bind(row_count)
            .bind(&key_id)
            .bind(&signature)
            .bind(&compressed)
            .bind(now)
            .execute(tx.conn())
            .await?;

            let ids: Vec<String> = rows.into_iter().map(|row| row.0).collect();
            sqlx::query("DELETE FROM trellis_platform.security_audit WHERE audit_id = ANY($1)")
                .bind(&ids)
                .execute(tx.conn())
                .await?;

            Ok(Some(AuditArchiveSignature {
                archive_id,
                installation_id: store.settings.instance_id.as_str().to_owned(),
                key_id,
                first_audit_id: first_id,
                last_audit_id: last_id,
                row_count: ids.len(),
                sha256,
                archived_at: now,
                signature,
            }))
        }))
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signature, Verifier as _, VerifyingKey};
    use flate2::read::GzDecoder;
    use std::io::Read as _;
    use trellis_local_postgres::test_harness::TestPostgres;
    use trellis_runtime_support::postgres::run_schema_migrator;

    async fn open_test_store() -> (TestPostgres, PostgresAuthorizationStore) {
        let pg = TestPostgres::new().await;
        run_schema_migrator(
            pg.pool(),
            "trellis_platform",
            &sqlx::migrate!("./migrations/platform"),
        )
        .await
        .unwrap();
        let store = PostgresAuthorizationStore::from_pool(
            pg.pool().clone(),
            ed25519_dalek::SigningKey::from_bytes(&[29; 32]),
            super::super::postgres::AuthSettings {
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
            },
        )
        .await
        .unwrap();
        store.initialize_issuer(1_000).await.unwrap();
        (pg, store)
    }

    #[tokio::test]
    async fn query_audit_filters_paginates_and_archives_with_valid_ed25519_signature() {
        let (_pg, store) = open_test_store().await;
        let actor_a = store
            .seed_administrator_and_console(
                "https://trellis.example",
                "admin",
                "Passw0rd!1234",
                1_000,
            )
            .await
            .unwrap();
        let actor_b = trellis_protocol::model::IdKind::User.generate();
        let id_old_1 = trellis_protocol::model::IdKind::Audit.generate();
        let id_old_2 = trellis_protocol::model::IdKind::Audit.generate();
        let id_new_1 = trellis_protocol::model::IdKind::Audit.generate();

        store
            .transaction("audit.test.seed", |tx| {
                let actor_a = actor_a.clone();
                let actor_b = actor_b.clone();
                let id_old_1 = id_old_1.clone();
                let id_old_2 = id_old_2.clone();
                let id_new_1 = id_new_1.clone();
                Box::pin(async move {
                    sqlx::query(
                        "INSERT INTO trellis_platform.principals \
                         (principal_id, kind, state, created_at, updated_at, version) \
                         VALUES ($1, 'user', 'active', 1, 1, 1)",
                    )
                    .bind(&actor_b)
                    .execute(tx.conn())
                    .await?;
                    sqlx::query("DELETE FROM trellis_platform.security_audit")
                        .execute(tx.conn())
                        .await?;
                    for (id, actor, kind, target, ts) in [
                        (&id_old_1, &actor_a, "rpc.users.create", "target-1", 100i64),
                        (&id_old_2, &actor_b, "rpc.users.disable", "target-2", 200i64),
                        (
                            &id_new_1,
                            &actor_a,
                            "rpc.users.create",
                            "target-3",
                            900_000i64,
                        ),
                    ] {
                        sqlx::query(
                            "INSERT INTO trellis_platform.security_audit \
                             (audit_id, tenant_id, actor_principal_id, kind, target_id, data_json, created_at) \
                             VALUES ($1, 'default', $2, $3, $4, '{\"ok\":true}'::jsonb, $5)",
                        )
                        .bind(id)
                        .bind(actor)
                        .bind(kind)
                        .bind(target)
                        .bind(ts)
                        .execute(tx.conn())
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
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
        .await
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
        .await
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
        .await
        .unwrap();
        assert_eq!(filtered.items.len(), 2);

        // Archive & compact rows older than cutoff
        // (now = 1_000_000, retention = 7 days -> cutoff = 395_200).
        let manifest = archive_and_compact_batch(&store, 1_000_000, MIN_AUDIT_RETENTION_SECONDS)
            .await
            .unwrap()
            .expect("expected archive batch");
        assert_eq!(manifest.row_count, 2);

        // Verify SHA-256 of the stored gzipped NDJSON, tenantId on every line,
        // and Ed25519 signature.
        let mut conn = store.pool().acquire().await.unwrap();
        let gz_bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT ndjson_gzip FROM trellis_platform.security_audit_archives WHERE archive_id = $1",
        )
        .bind(&manifest.archive_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        let actual_sha = URL_SAFE_NO_PAD.encode(Sha256::digest(&gz_bytes));
        assert_eq!(manifest.sha256, actual_sha);

        let mut ndjson = String::new();
        GzDecoder::new(gz_bytes.as_slice())
            .read_to_string(&mut ndjson)
            .unwrap();
        for line in ndjson.lines() {
            let parsed: Value = serde_json::from_str(line).unwrap();
            assert_eq!(parsed["tenantId"], "default");
        }

        let public_key_b64: String = sqlx::query_scalar(
            "SELECT public_key FROM trellis_platform.authorization_issuers WHERE key_id = $1",
        )
        .bind(&manifest.key_id)
        .fetch_one(&mut *conn)
        .await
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
            "archiveId": manifest.archive_id,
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
        .await
        .unwrap();
        assert_eq!(remaining.items.len(), 1);
        assert_eq!(remaining.items[0].audit_id.to_string(), id_new_1);
    }
}
