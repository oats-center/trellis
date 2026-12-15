//! Never hold a database transaction across DNS, a challenge or a service
//! decision. Replacing or disabling the proposal invalidates its claim.
use super::super::{http_dispatch::Workspace, remote_http};
use super::{reserve, AuthError};
use serde_json::{json, Value};
use sqlx::Row;
use std::time::Duration;
use trellis_protocol::model::{IdKind, TokenKind};

pub(super) async fn verify(
    workspace: Workspace,
    row: sqlx::postgres::PgRow,
) -> Result<(), AuthError> {
    let store = &workspace.store;
    let tid = store.tenant_id();
    let id: &str = row.get("subscription_id");
    let proposal: Value = row.get("proposal");
    let claim: &str = row.get("verifying");
    let url = url::Url::parse(proposal["url"].as_str().ok_or(AuthError::Denied)?)
        .map_err(|_| AuthError::Denied)?;
    let challenge = async {
        if !remote_http::public_url(&url) {
            return None;
        }
        if row.get::<bool, _>("needs_challenge") {
            let token = TokenKind::HookChallenge.generate().ok()?;
            let body = json!({"challenge":token});
            let mut response = remote_http::client()
                .timeout(Duration::from_secs(10))
                .build()
                .ok()?
                .post(url.clone())
                .header("Trellis-Webhook-Type", "challenge")
                .json(&body)
                .send()
                .await
                .ok()?;
            if response.status() != reqwest::StatusCode::OK {
                return None;
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.ok()? {
                if bytes.len() + chunk.len() > 4096 {
                    return None;
                }
                bytes.extend_from_slice(&chunk);
            }
            if serde_json::from_slice::<Value>(&bytes).ok()? != body {
                return None;
            }
        }
        let answer = workspace
            .decide(&proposal, false, &proposal["request"])
            .await
            .ok()?;
        if answer["allow"] != true || answer["constraints"] != proposal["constraints"] {
            return None;
        }
        let stream = async_nats::jetstream::new(workspace.nats.clone())
            .get_stream(crate::resources::EVENT_STREAM)
            .await
            .ok()?;
        Some(stream.cached_info().state.last_sequence as i64)
    };
    let sequence = tokio::time::timeout(Duration::from_secs(20), challenge)
        .await
        .ok()
        .flatten();
    let now = crate::clock::unix_now();
    let mut tx = store.pool().begin().await?;
    let Some(active) = sqlx::query("SELECT source_id,verified,version,filters,
                                    verified AND NOT suspended AND proposed_key IS NULL
                                    AND customer->'request'->'input'=proposal->'request'->'input'
                                    AND customer->'constraints'=proposal->'constraints' AS carry,
                                    trellis_platform.hook_allowed(tenant_id,subscriber,proposal,$4) AS allowed
                                    FROM trellis_platform.hook_destinations WHERE tenant_id=$1 AND subscription_id=$2
                                    AND verifying=$3 AND disabled_at IS NULL FOR UPDATE")
        .bind(tid)
        .bind(id)
        .bind(claim)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(());
    };
    let Some(seq) = sequence.filter(|_| active.get("allowed")) else {
        sqlx::query(
            "UPDATE trellis_platform.hook_destinations SET verifying=NULL,verify_due=NULL
                     WHERE tenant_id=$1 AND subscription_id=$2",
        )
        .bind(tid)
        .bind(id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(());
    };
    let source: &str = active.get("source_id");
    let carry = active.get::<Option<bool>, _>("carry").unwrap_or(false);
    if active.get("verified") {
        let (count, bytes, total): (i32, i64, i32) = sqlx::query_as("WITH discarded AS (
             SELECT delivery_id,state,octet_length(body) AS bytes
             FROM trellis_platform.hook_deliveries d WHERE tenant_id=$1 AND subscription_id=$2
             AND state IN ('pending','dead') AND (NOT $3 OR EXISTS (
             SELECT FROM jsonb_each($4) f WHERE
             (convert_from(body,'UTF8')::jsonb #> string_to_array(f.key,'.')) IS DISTINCT FROM f.value))
             FOR UPDATE
             ), changed AS (
             UPDATE trellis_platform.hook_deliveries d SET state='cancelled' FROM discarded x
             WHERE d.tenant_id=$1 AND d.delivery_id=x.delivery_id RETURNING x.state,x.bytes
             ) SELECT count(*) FILTER(WHERE state='pending')::int,
             COALESCE(sum(bytes) FILTER(WHERE state='pending'),0),count(*)::int FROM changed")
            .bind(tid)
            .bind(id)
            .bind(carry)
            .bind(&proposal["filters"])
            .fetch_one(&mut *tx)
            .await?;
        reserve(&mut tx, tid, -count, -bytes).await?;
        sqlx::query("INSERT INTO trellis_platform.hook_transitions(tenant_id,subscription_id,version,last_sequence,filters,cancelled,
                       changed_at)
                     VALUES($1,$2,$3,$4,$5,$6,$7)")
            .bind(tid)
            .bind(id)
            .bind(active.get::<i64, _>("version"))
            .bind(seq)
            .bind(active.get::<Value, _>("filters"))
            .bind(total)
            .bind(now)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query(
        "UPDATE trellis_platform.hook_sources SET first_sequence=least(first_sequence,$3)
                 WHERE tenant_id=$1 AND source_id=$2",
    )
    .bind(tid)
    .bind(source)
    .bind(seq + 1)
    .execute(&mut *tx)
    .await?;
    sqlx::query("UPDATE trellis_platform.hook_destinations SET
                 version=version+verified::int,verified=true,suspended=false,customer=proposal,
                 first_sequence=CASE WHEN $3 THEN first_sequence ELSE $4 END,
                 url=proposal->>'url',filters=proposal->'filters',revision=(proposal->>'revision')::bigint,
                 sealed_secret=coalesce(proposed_key,sealed_secret),
                 sealed_previous=CASE WHEN proposed_key IS NULL THEN sealed_previous END,
                 overlap_until=CASE WHEN proposed_key IS NULL THEN overlap_until END,
                 proposal=NULL,proposed_key=NULL,verifying=NULL,verify_due=NULL
                 WHERE tenant_id=$1 AND subscription_id=$2")
        .bind(tid)
        .bind(id)
        .bind(carry)
        .bind(seq + 1)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    store.wake_outgoing();
    Ok(())
}

pub(super) async fn claim(
    workspace: &Workspace,
) -> Result<Option<sqlx::postgres::PgRow>, AuthError> {
    let now = crate::clock::unix_now();
    Ok(sqlx::query("UPDATE trellis_platform.hook_destinations SET verifying=$3,verify_due=$2::bigint+30
                    WHERE tenant_id=$1 AND subscription_id=(
                    SELECT subscription_id FROM trellis_platform.hook_destinations
                    WHERE tenant_id=$1 AND verify_due<=$2 AND disabled_at IS NULL
                    ORDER BY verify_due LIMIT 1 FOR UPDATE SKIP LOCKED)
                    RETURNING subscription_id,verifying,proposal,(proposed_key IS NOT NULL OR suspended)
                      AS needs_challenge")
        .bind(workspace.store.tenant_id())
        .bind(now)
        .bind(IdKind::Request.generate())
        .fetch_optional(workspace.store.pool())
        .await?)
}
