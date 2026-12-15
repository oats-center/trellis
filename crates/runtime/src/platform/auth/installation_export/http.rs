//! Portable bridge configuration. All cutover actions require an explicit
//! management mutation on the destination. No source queue position travels.
use super::super::{http_bridge, outgoing::Mapping, postgres::decode};
use super::{
    attempt, damaged, records, AuthError, OAuthStorage, Outcome, PgConnection, PgTx, Received,
    STANDARD,
};
use base64::Engine;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub(super) async fn read(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    now: i64,
    records: &mut BTreeMap<&'static str, Vec<Value>>,
) -> Result<(), AuthError> {
    // Name the fields that may leave an installation. In particular no raw
    // bearer, challenge, unverified proposal, or request authority is portable.
    for (kind, statement) in [
        ("serviceAccounts", "SELECT to_jsonb(a) FROM (
                             SELECT p.tenant_id,p.principal_id,p.state,p.service_account_name,p.version,p.created_at,
                             (SELECT jsonb_agg(jsonb_build_object('grant_id',d.grant_id,'capability_id',
                               d.capability_id,
                             'generation',d.capability_generation,'expires_at',d.expires_at,'grants',c.grants))
                             FROM trellis_platform.direct_capabilities d JOIN trellis_platform.capability_identities c
                             ON (c.tenant_id,c.capability_id,c.identity_generation)=(d.capability_tenant_id,d.capability_id,
                               d.capability_generation)
                             WHERE d.tenant_id=p.tenant_id AND d.principal_id=p.principal_id
                               AND d.capability_tenant_id IN (d.tenant_id,'system')
                             AND c.state='active' AND (d.expires_at IS NULL OR d.expires_at>$1)) grants,
                             (SELECT jsonb_agg(jsonb_build_object('assignment_id',m.assignment_id,'role_id',m.role_id,
                             'generation',m.role_generation,'expires_at',m.expires_at,'capabilities',
                               r.capabilities_json))
                             FROM trellis_platform.role_assignments m JOIN trellis_platform.roles r
                               ON r.role_id=m.role_id
                             AND r.identity_generation=m.role_generation AND r.tenant_id=m.tenant_id
                               AND r.state='active'
                             WHERE m.tenant_id=p.tenant_id AND m.principal_id=p.principal_id
                               AND (m.expires_at IS NULL OR m.expires_at>$1)) assignments
                             FROM trellis_platform.principals p WHERE p.kind='service_account' AND p.state!='revoked'
                             ORDER BY p.tenant_id,p.principal_id) a"),
        ("httpApis", "SELECT to_jsonb(a) FROM (
                      SELECT h.tenant_id,h.api_id,h.generation,h.revision,
                      (SELECT jsonb_agg(jsonb_build_object('revision',r.revision,'evidence',
                        r.evidence,'accepted_at',r.accepted_at)
                      ORDER BY r.revision) FROM trellis_platform.http_revisions r
                      WHERE (r.tenant_id,r.api_id,r.generation)=(h.tenant_id,h.api_id,h.generation)) revisions
                      FROM trellis_platform.http_apis h WHERE NOT retired ORDER BY tenant_id,api_id) a"),
        ("httpMounts", "SELECT to_jsonb(a) FROM (
                        SELECT tenant_id,mount_id,api_id,generation,m.revision,segment,starts_enabled,origins,
                          version,anonymous_principals,control_projections
                        FROM trellis_platform.http_mounts m JOIN trellis_platform.http_apis USING(tenant_id,api_id,
                          generation)
                        WHERE NOT retired ORDER BY tenant_id,mount_id) a"),
        ("httpKeys", "SELECT to_jsonb(a) FROM (
                      SELECT tenant_id,key_id,owner_id,name,verifier,
                      CASE WHEN overlap_until>$1 THEN previous_verifier END previous_verifier,
                      CASE WHEN overlap_until>$1 THEN overlap_until END overlap_until,expires_at,version,
                        approved_at,last_used_at,
                      (SELECT jsonb_agg(jsonb_build_object('api_id',api_id,'generation',generation))
                      FROM trellis_platform.http_key_apis a JOIN trellis_platform.http_apis h
                        USING(tenant_id,api_id,generation)
                      WHERE a.tenant_id=k.tenant_id AND a.key_id=k.key_id AND NOT h.retired) apis,
                      (SELECT jsonb_agg(jsonb_build_object('capability_id',capability_id,'identity_generation',
                        identity_generation,
                      'consent_revision',consent_revision,'grants',grants))
                      FROM trellis_platform.http_approvals a WHERE a.tenant_id=k.tenant_id
                        AND a.key_id=k.key_id) approvals
                      FROM trellis_platform.http_keys k WHERE verifier IS NOT NULL AND (expires_at IS NULL
                        OR expires_at>$1)
                      ORDER BY tenant_id,key_id) a"),
        ("hookSubscriptions", "SELECT to_jsonb(a) FROM (
                               SELECT tenant_id,subscription_id,api_id,generation,revision,hook,filters,url,
                                 issuer_pem,
                               encode(sealed_secret,'base64') secret,CASE
                                 WHEN overlap_until>$1 THEN encode(sealed_previous,'base64') END previous,
                               CASE WHEN overlap_until>$1 THEN overlap_until END overlap_until,subscriber,customer,
                                 version,created_at
                               FROM trellis_platform.hook_destinations WHERE disabled_at IS NULL AND verified
                               ORDER BY tenant_id,subscription_id) a"),
    ] {
        let mut sql = sqlx::query_scalar::<_, Value>(statement);
        if statement.contains("$1") {
            sql = sql.bind(now)
        }
        let mut rows = sql.fetch_all(&mut *conn).await?;
        if kind == "hookSubscriptions" {
            for row in &mut rows {
                for field in ["secret", "previous"] {
                    if let Some(encoded) = row[field].as_str() {
                        let bytes = STANDARD
                            .decode(encoded.replace('\n', ""))
                            .map_err(damaged)?;
                        let plain = storage.authority.unseal_bytes(
                            "outgoing",
                            row["subscription_id"]
                                .as_str()
                                .ok_or(AuthError::Unavailable)?,
                            &bytes,
                        )?;
                        row[field] = Value::String(STANDARD.encode(plain));
                    }
                }
            }
        }
        records.insert(kind, rows);
    }
    Ok(())
}

pub(super) async fn restore(
    tx: &mut PgTx<'_>,
    storage: &OAuthStorage,
    received: &Received,
    now: i64,
    admin: &str,
    outcome: &mut Outcome,
) -> Result<(), AuthError> {
    let mut installed = BTreeSet::new();
    let mut accounts = BTreeSet::new();
    for (kind, field) in [
        ("serviceAccounts", "principal_id"),
        ("httpApis", "api_id"),
        ("httpMounts", "mount_id"),
        ("httpKeys", "key_id"),
        ("hookSubscriptions", "subscription_id"),
    ] {
        for row in records(received, kind) {
            let text = |key: &str| {
                row[key]
                    .as_str()
                    .ok_or_else(|| damaged(format!("missing {kind}.{key}")))
            };
            let tid = text("tenant_id")?;
            let id = text(field)?;
            let generation = row["generation"].as_i64().unwrap_or_default();
            let api = row["api_id"].as_str().unwrap_or_default();
            let identity = (tid.to_owned(), api.to_owned(), generation);
            let installed_here = |api: &str, generation: i64| {
                installed.contains(&(tid.to_owned(), api.to_owned(), generation))
            };
            let same_owner = |owner: &str| {
                accounts.contains(&(tid.to_owned(), owner.to_owned()))
                    || outcome.people.get(owner).is_some_and(|here| here == owner)
            };
            let eligible = match kind {
                "httpKeys" => {
                    same_owner(text("owner_id")?)
                        && row["apis"].as_array().is_some_and(|items| {
                            !items.is_empty()
                                && items.iter().all(|item| {
                                    installed_here(
                                        item["api_id"].as_str().unwrap_or_default(),
                                        item["generation"].as_i64().unwrap_or_default(),
                                    )
                                })
                        })
                }
                "httpMounts" | "hookSubscriptions" => {
                    installed_here(api, generation)
                        && row["subscriber"].as_str().is_none_or(same_owner)
                }
                _ => true,
            };
            if !eligible {
                outcome.skipped(
                    kind,
                    id,
                    "the original owner or HTTP API generation was not imported",
                );
                continue;
            }
            let result = attempt(tx, |tx| {
                Box::pin(async move {
                    let conn = tx.conn();
                    let conflict = || {
                        AuthError::Conflict(
                            "identity, workspace, consent or publication conflict".into(),
                        )
                    };
                    let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM trellis_platform.tenants WHERE tenant_id=$1 AND kind='workspace')")
                        .bind(tid)
                        .fetch_one(&mut *conn)
                        .await?;
                    if !active {
                        return Err(conflict());
                    }
                    match kind {
                        "serviceAccounts" => {
                            let count = sqlx::query("INSERT INTO trellis_platform.principals
                                                     (tenant_id,principal_id,state,kind,service_account_name,
                                                       version,created_at,updated_at,disabled_at)
                                                     SELECT tenant_id,principal_id,state,'service_account',
                                                       service_account_name,version,created_at,$2,
                                                     CASE WHEN state='disabled' THEN $2::bigint END
                                                       FROM jsonb_populate_record(NULL::trellis_platform.principals,$1)
                                                     ON CONFLICT DO NOTHING")
                                .bind(row)
                                .bind(now)
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            if count != 1 {
                                return Err(conflict());
                            }
                            let grants = sqlx::query("INSERT INTO trellis_platform.direct_capabilities
                                 SELECT g.grant_id,$1,$2,c.tenant_id,g.capability_id,g.generation,1,g.expires_at,$3
                                 FROM jsonb_to_recordset($4) AS g(grant_id text,capability_id text,
                                   generation bigint,expires_at bigint,grants text)
                                 JOIN trellis_platform.capability_identities c ON c.tenant_id IN ($1,'system')
                                   AND c.capability_id=g.capability_id
                                 AND c.identity_generation=g.generation AND c.grants=g.grants AND c.state='active'
                                 ON CONFLICT DO NOTHING")
                                .bind(tid)
                                .bind(id)
                                .bind(now)
                                .bind(row["grants"].as_array().cloned().map(Value::Array))
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            let assignments = sqlx::query("INSERT INTO trellis_platform.role_assignments
                                 SELECT a.assignment_id,$1,$2,a.role_id,a.generation,1,a.expires_at,$3
                                 FROM jsonb_to_recordset($4) AS a(assignment_id text,role_id text,
                                   generation bigint,expires_at bigint,capabilities jsonb)
                                 JOIN trellis_platform.roles r ON r.tenant_id=$1 AND r.role_id=a.role_id
                                   AND r.identity_generation=a.generation
                                 AND r.capabilities_json=a.capabilities AND r.state='active' ON CONFLICT DO NOTHING")
                                .bind(tid)
                                .bind(id)
                                .bind(now)
                                .bind(row["assignments"].as_array().cloned().map(Value::Array))
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            if grants != row["grants"].as_array().map_or(0, |v| v.len() as u64)
                                || assignments
                                    != row["assignments"].as_array().map_or(0, |v| v.len() as u64)
                            {
                                return Err(conflict());
                            }
                        }
                        "httpApis" => {
                            let count = sqlx::query("INSERT INTO trellis_platform.http_apis(tenant_id,api_id,generation,revision)
                                                     SELECT tenant_id,api_id,generation,revision
                                                       FROM jsonb_populate_record(NULL::trellis_platform.http_apis,$1)
                                                     WHERE NOT EXISTS(SELECT FROM trellis_platform.http_apis
                                                       WHERE tenant_id=$2 AND api_id=$3) ON CONFLICT DO NOTHING")
                                .bind(row)
                                .bind(tid)
                                .bind(id)
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            if count != 1 {
                                return Err(conflict());
                            }
                            let revisions = row["revisions"].as_array().ok_or_else(conflict)?;
                            for rev in revisions {
                                let evidence = rev["evidence"].as_str().ok_or_else(conflict)?;
                                let graph = trellis_idl::compile_evidence(decode(evidence)?)
                                    .map_err(|_| conflict())?;
                                http_bridge::verify_publication(conn, tid, id, &graph).await?;
                                let openapi = graph
                                    .root_package()
                                    .http_apis()
                                    .values()
                                    .find(|h| h.identity.as_str() == id)
                                    .ok_or_else(conflict)?
                                    .openapi(&graph)
                                    .map_err(|_| conflict())?;
                                sqlx::query("INSERT INTO trellis_platform.http_revisions
                                             (tenant_id,api_id,generation,revision,evidence,openapi,accepted_by,
                                               accepted_at)
                                             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)")
                                    .bind(tid)
                                    .bind(id)
                                    .bind(generation)
                                    .bind(rev["revision"].as_i64().ok_or_else(conflict)?)
                                    .bind(evidence)
                                    .bind(openapi)
                                    .bind(admin)
                                    .bind(rev["accepted_at"].as_i64().unwrap_or(now))
                                    .execute(&mut *conn)
                                    .await?;
                            }
                            if !revisions.iter().any(|r| r["revision"] == row["revision"]) {
                                return Err(conflict());
                            }
                        }
                        "httpMounts" => {
                            let n = sqlx::query("INSERT INTO trellis_platform.http_mounts
                                                 (tenant_id,mount_id,api_id,generation,revision,segment,
                                                   starts_enabled,origins,version,anonymous_principals,
                                                   control_projections,enabled)
                                                 SELECT tenant_id,mount_id,api_id,generation,revision,segment,
                                                   starts_enabled,origins,version,anonymous_principals,
                                                   control_projections,false
                                                 FROM jsonb_populate_record(NULL::trellis_platform.http_mounts,$1) m
                                                 WHERE NOT EXISTS (SELECT FROM trellis_platform.http_mounts x
                                                   WHERE x.enabled AND x.segment=m.segment)
                                                 ON CONFLICT DO NOTHING")
                                .bind(row)
                                .execute(conn)
                                .await?
                                .rows_affected();
                            if n != 1 {
                                return Err(conflict());
                            }
                        }
                        "httpKeys" => {
                            let count = sqlx::query("INSERT INTO trellis_platform.http_keys
                                                     (tenant_id,key_id,owner_id,name,verifier,previous_verifier,
                                                       overlap_until,expires_at,version,approved_at,last_used_at,
                                                       approved_by,pending_import)
                                                     SELECT tenant_id,key_id,owner_id,name,verifier,
                                                       previous_verifier,overlap_until,expires_at,version,
                                                       approved_at,last_used_at,$2,true
                                                     FROM jsonb_populate_record(NULL::trellis_platform.http_keys,$1)
                                                     WHERE expires_at IS NULL OR expires_at>$3 ON CONFLICT DO NOTHING")
                                .bind(row)
                                .bind(admin)
                                .bind(now)
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            if count != 1 {
                                return Err(conflict());
                            }
                            sqlx::query("INSERT INTO trellis_platform.http_key_apis(tenant_id,key_id,api_id,generation)
                                         SELECT $1,$2,api_id,generation FROM jsonb_to_recordset($3)
                                           AS a(api_id text,generation bigint)")
                                .bind(tid)
                                .bind(id)
                                .bind(&row["apis"])
                                .execute(&mut *conn)
                                .await?;
                            let n = sqlx::query("INSERT INTO trellis_platform.http_approvals
                                                 (tenant_id,key_id,capability_id,identity_generation,
                                                   consent_revision,grants,capability_tenant_id)
                                                 SELECT DISTINCT $1,$2,a.capability_id,a.identity_generation,
                                                   a.consent_revision,a.grants,c.capability_tenant_id
                                                 FROM jsonb_to_recordset($3) AS a(capability_id text,
                                                   identity_generation bigint,consent_revision bigint,grants text)
                                                 JOIN trellis_platform.http_eligible c USING(capability_id,
                                                   identity_generation,consent_revision,grants)
                                                 WHERE c.tenant_id=$1 AND c.principal_id=$4
                                                   AND (c.expires_at IS NULL OR c.expires_at>$5)")
                                .bind(tid)
                                .bind(id)
                                .bind(row["approvals"].as_array().cloned().map(Value::Array))
                                .bind(text("owner_id")?)
                                .bind(now)
                                .execute(conn)
                                .await?
                                .rows_affected();
                            if n != row["approvals"].as_array().map_or(0, |v| v.len() as u64) {
                                return Err(conflict());
                            }
                        }
                        "hookSubscriptions" => {
                            let evidence: String = sqlx::query_scalar("SELECT evidence FROM trellis_platform.http_revisions
                                 WHERE tenant_id=$1 AND api_id=$2 AND generation=$3 AND revision=$4")
                                .bind(tid)
                                .bind(api)
                                .bind(generation)
                                .bind(row["revision"].as_i64().ok_or_else(conflict)?)
                                .fetch_optional(&mut *conn)
                                .await?
                                .ok_or_else(conflict)?;
                            let graph = trellis_idl::compile_evidence(decode(&evidence)?)
                                .map_err(|_| conflict())?;
                            let mapping = Mapping::new(&graph, api, text("hook")?)?;
                            if mapping.customer.is_some() != row["subscriber"].is_string() {
                                return Err(conflict());
                            }
                            let (source, epoch) = mapping.allocate(conn, tid, i64::MAX).await?;
                            let seal = |encoded: &str| {
                                storage.authority.seal_bytes(
                                    "outgoing",
                                    id,
                                    &STANDARD.decode(encoded).map_err(damaged)?,
                                )
                            };
                            let n = sqlx::query("INSERT INTO trellis_platform.hook_destinations
                                                 (tenant_id,subscription_id,api_id,generation,revision,hook,
                                                   filters,url,issuer_pem,overlap_until,subscriber,customer,
                                                   version,created_at,
                                                 sealed_secret,sealed_previous,source_id,epoch,first_sequence,
                                                   approved_by,suspended)
                                                 SELECT tenant_id,subscription_id,api_id,generation,revision,hook,
                                                   filters,url,issuer_pem,overlap_until,subscriber,customer,
                                                   version,created_at,
                                                 $2,$3,$4,$5,9223372036854775807,$6,true
                                                 FROM jsonb_populate_record(NULL::trellis_platform.hook_destinations,$1) ON CONFLICT DO NOTHING")
                                .bind(row)
                                .bind(seal(text("secret")?)?)
                                .bind(row["previous"].as_str().map(seal).transpose()?)
                                .bind(source)
                                .bind(epoch)
                                .bind(admin)
                                .execute(conn)
                                .await?
                                .rows_affected();
                            if n != 1 {
                                return Err(conflict());
                            }
                        }
                        _ => unreachable!(),
                    }
                    Ok(())
                })
            })
            .await?;
            match result {
                Ok(()) => {
                    if kind == "serviceAccounts" {
                        accounts.insert((tid.to_owned(), id.to_owned()));
                    }
                    if kind == "httpApis" {
                        installed.insert(identity);
                    }
                    outcome.created(kind, id)
                }
                Err(reason) => outcome.skipped(kind, id, reason),
            }
        }
    }
    Ok(())
}
