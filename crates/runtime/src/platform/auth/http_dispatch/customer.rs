//! Subscription control derives the owner from the credential. A proposal
//! cannot replace the live receiver until a worker verifies that exact URL.
use super::super::{
    outgoing::{reserve, Mapping},
    remote_http,
};
use super::*;
use serde_json::Value;
use sqlx::PgConnection;

pub(super) struct Control {
    pub(super) workspace: Workspace,
    pub(super) mount: Mount,
    pub(super) verifier: String,
    pub(super) revision: i64,
}

impl From<sqlx::Error> for Failure {
    fn from(error: sqlx::Error) -> Self {
        AuthError::from(error).into()
    }
}

impl Workspace {
    pub(in crate::platform::auth) async fn decide(
        &self,
        proposal: &Value,
        delivery: bool,
        request: &Value,
    ) -> Result<Value, AuthError> {
        let field = |key: &str| {
            proposal[key]
                .as_str()
                .map(str::to_owned)
                .ok_or(AuthError::Unavailable)
        };
        let prefix = if delivery {
            "AuthorizeDelivery"
        } else {
            "AuthorizeSubscription"
        };
        let admission = Arc::new(Admission {
            mount: Mount {
                id: String::new(),
                version: 0,
                api: field("api")?,
                generation: proposal["generation"]
                    .as_i64()
                    .ok_or(AuthError::Unavailable)?,
            },
            api: field("native")?,
            decision: true,
            anonymous: false,
            verifier: None,
            deployment: None,
            action: CatalogActionIdentity {
                kind: ApiSurfaceKind::Rpc,
                direction: PermissionAction::Call,
                name: format!("{prefix}{}", field("decision")?),
            },
        });
        let (context, created) = self
            .store
            .transaction("hook.decision", |tx| {
                let (workspace, admission) = (self.clone(), admission.clone());
                Box::pin(async move { admission.check(tx, &workspace).await })
            })
            .await?;
        let call = self
            .certified_call(
                &context,
                created,
                IdKind::Request.generate(),
                Instant::now() + Duration::from_secs(5),
            )
            .await?;
        call.send(request).await.map_err(|_| AuthError::Unavailable)
    }
}

impl Control {
    // Re-evaluate the credential in the transaction that records the proposal.
    async fn owner(
        &self,
        conn: &mut PgConnection,
        hook: &str,
        native: &str,
    ) -> Result<(String, String, Value), AuthError> {
        let tid = self.workspace.store.tenant_id();
        let m = &self.mount;
        let now = crate::clock::unix_now();
        let (key, owner): (String, String) = sqlx::query_as("SELECT k.key_id,k.owner_id FROM trellis_platform.http_keys k
             JOIN trellis_platform.http_key_apis a USING(tenant_id,key_id)
             JOIN trellis_platform.http_mounts m USING(tenant_id,api_id,generation)
             JOIN trellis_platform.principals p ON p.principal_id=k.owner_id
             JOIN trellis_platform.tenants t ON t.tenant_id=k.tenant_id
             WHERE k.tenant_id=$1 AND m.mount_id=$2 AND m.version=$3 AND m.enabled
             AND t.state='active' AND p.state='active' AND (p.kind='user' OR (p.kind='service_account'
               AND p.tenant_id=$1))
             AND (k.verifier=$4 OR (k.previous_verifier=$4 AND k.overlap_until>$5))
             AND NOT k.pending_import AND (k.expires_at IS NULL OR k.expires_at>$5) FOR SHARE OF k,m")
            .bind(tid)
            .bind(&m.id)
            .bind(m.version)
            .bind(&self.verifier)
            .bind(now)
            .fetch_optional(&mut *conn)
            .await?
            .ok_or(AuthError::Retired)?;
        let approval = sqlx::query_scalar("SELECT jsonb_build_object('capability',c.capability_id,'identity',c.identity_generation,'consent',c.consent_revision)
                                           FROM trellis_platform.http_approvals c
                                             JOIN trellis_platform.http_eligible e
                                           USING(tenant_id,capability_tenant_id,capability_id,identity_generation,consent_revision)
                                           WHERE c.tenant_id=$1 AND c.key_id=$2 AND e.principal_id=$3
                                             AND e.api_id=$4 AND $5=ANY(e.managed_hooks)
                                           AND (e.expires_at IS NULL OR e.expires_at>$6) ORDER BY c.capability_id
                                             LIMIT 1")
            .bind(tid)
            .bind(&key)
            .bind(&owner)
            .bind(native)
            .bind(hook)
            .bind(now)
            .fetch_optional(conn)
            .await?
            .ok_or(AuthError::Denied)?;
        Ok((key, owner, approval))
    }

    pub(super) async fn run(
        self,
        method: &str,
        segment: &str,
        target: &str,
        body: &[u8],
        query: Option<&str>,
    ) -> Result<Response, Failure> {
        let parts = target.split('/').collect::<Vec<_>>();
        let [name, "subscriptions", tail @ ..] = parts.as_slice() else {
            return Err(MISSING);
        };
        let name = *name;
        let status_url =
            |id: &str| format!("/api/{segment}/_trellis/hooks/{name}/subscriptions/{id}");
        let id = tail.first().copied().unwrap_or("");
        if tail.len() > 2
            || (!tail.is_empty() && parse_id(id, &[IdKind::HookSubscription]).is_err())
        {
            return Err(MISSING);
        }
        let store = &self.workspace.store;
        let tid = store.tenant_id();
        let m = &self.mount;
        let (evidence, openapi): (String, Value) = sqlx::query_as("SELECT evidence,openapi FROM trellis_platform.http_revisions WHERE tenant_id=$1 AND api_id=$2 AND generation=$3
               AND revision=$4")
            .bind(tid)
            .bind(&m.api)
            .bind(m.generation)
            .bind(self.revision)
            .fetch_one(store.pool())
            .await?;
        let graph = trellis_idl::compile_evidence(
            serde_json::from_str(&evidence).map_err(|_| UNAVAILABLE)?,
        )
        .map_err(|_| UNAVAILABLE)?;
        let mapping = Mapping::new(&graph, &m.api, name)?;
        let (decision, input) = mapping.customer.as_ref().ok_or(MISSING)?;
        let mut tx = store.pool().begin().await?;
        let (key, owner, approval) = self.owner(&mut tx, decision, &mapping.api).await?;
        let now = crate::clock::unix_now();
        store.note_http_use(tid, &key, now);
        if method == "GET" && tail.len() <= 1 {
            let after = query.and_then(|q| q.strip_prefix("after=")).unwrap_or("");
            if !after.is_empty() {
                parse_id(after, &[IdKind::HookSubscription]).map_err(|_| INVALID)?;
            }
            let mut items: Vec<Value> = sqlx::query_scalar("SELECT jsonb_build_object('subscriptionId',s.subscription_id,'revision',s.version,
                 'url',s.url,'active',verified AND NOT suspended AND disabled_at IS NULL,
                 'status',CASE WHEN disabled_at IS NOT NULL THEN 'disabled' WHEN suspended THEN 'suspended'
                 WHEN verify_due IS NOT NULL THEN 'pending' WHEN proposal IS NOT NULL THEN 'failed'
                   ELSE 'verified' END,
                 'pending',(SELECT count(*) FROM trellis_platform.hook_deliveries d WHERE d.tenant_id=$1
                   AND d.subscription_id=s.subscription_id AND state='pending'),
                 'failed',(SELECT count(*) FROM trellis_platform.hook_deliveries d WHERE d.tenant_id=$1
                   AND d.subscription_id=s.subscription_id AND state='dead'),
                 'cancelled',(SELECT coalesce(jsonb_object_agg(version,cancelled),'{}')
                   FROM trellis_platform.hook_transitions t WHERE t.tenant_id=$1
                   AND t.subscription_id=s.subscription_id))
                 FROM trellis_platform.hook_destinations s
                 WHERE tenant_id=$1 AND subscriber=$2 AND api_id=$3 AND generation=$4 AND hook=$5
                 AND ($6='' OR subscription_id=$6) AND subscription_id>$7 ORDER BY subscription_id LIMIT 51")
                .bind(tid)
                .bind(owner)
                .bind(&m.api)
                .bind(m.generation)
                .bind(name)
                .bind(id)
                .bind(after)
                .fetch_all(&mut *tx)
                .await?;
            if !id.is_empty() {
                return Ok(Json(items.pop().ok_or(MISSING)?).into_response());
            }
            let next = if items.len() > 50 {
                items.pop();
                items.last().map(|item| item["subscriptionId"].clone())
            } else {
                None
            };
            return Ok(Json(json!({"items":items,"next":next})).into_response());
        }
        let (version, url) = if !id.is_empty() {
            sqlx::query_as::<_, (i64, String)>("SELECT version,url FROM trellis_platform.hook_destinations
                                                WHERE tenant_id=$1 AND subscriber=$2 AND api_id=$3
                                                  AND generation=$4 AND hook=$5 AND subscription_id=$6
                                                AND disabled_at IS NULL FOR UPDATE")
                .bind(tid)
                .bind(&owner)
                .bind(&m.api)
                .bind(m.generation)
                .bind(name)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(MISSING)?
        } else {
            (0, String::new())
        };
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|_| UNAVAILABLE)?;
        match (method, tail) {
            ("DELETE", [_]) => {
                sqlx::query("UPDATE trellis_platform.hook_destinations SET disabled_at=$3,version=version+1,sealed_secret=NULL,
                               sealed_previous=NULL,
                             proposal=NULL,proposed_key=NULL,verifying=NULL,verify_due=NULL WHERE tenant_id=$1
                               AND subscription_id=$2")
                    .bind(tid)
                    .bind(id)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                let (count, bytes): (i32, i64) = sqlx::query_as("WITH cancelled AS (UPDATE trellis_platform.hook_deliveries SET state='cancelled'
                     WHERE tenant_id=$1 AND subscription_id=$2 AND state='pending' RETURNING octet_length(body)
                       AS size)
                     SELECT count(*)::int,COALESCE(sum(size),0) FROM cancelled")
                    .bind(tid)
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await?;
                reserve(&mut tx, tid, -count, -bytes).await?;
                tx.commit().await?;
                return Ok(Status::NO_CONTENT.into_response());
            }
            ("POST", [_, "rotate"]) => {
                if sqlx::query("UPDATE trellis_platform.hook_destinations SET version=version+1,sealed_previous=sealed_secret,
                                sealed_secret=$3,overlap_until=$4 WHERE tenant_id=$1 AND subscription_id=$2
                                  AND verified AND proposal IS NULL AND NOT suspended")
                    .bind(tid)
                    .bind(id)
                    .bind(store.seal_bytes("outgoing", id, &secret)?)
                    .bind(now + 86400)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    != 1
                {
                    return Err(Failure(Status::CONFLICT, String::new()));
                }
                tx.commit().await?;
                return Ok(Json(
                    json!({"revision":version+1,"signingSecret":URL_SAFE_NO_PAD.encode(secret)}),
                )
                .into_response());
            }
            ("POST", [_, "verify"]) => {
                if sqlx::query(
                    "UPDATE trellis_platform.hook_destinations SET verifying=NULL,verify_due=$3
                                WHERE tenant_id=$1 AND subscription_id=$2 AND proposal IS NOT NULL",
                )
                .bind(tid)
                .bind(id)
                .bind(now)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    != 1
                {
                    return Err(MISSING);
                }
                tx.commit().await?;
                store.wake_outgoing();
                return Ok((
                    Status::ACCEPTED,
                    Json(
                        json!({"subscriptionId":id,"revision":version,"statusUrl":status_url(id)}),
                    ),
                )
                    .into_response());
            }
            ("POST", []) | ("PUT", [_]) => {}
            _ => return Err(MISSING),
        }
        tx.commit().await?;
        let body = Value::Object(trellis_idl::http::parse_http_object(body).map_err(|_| INVALID)?);
        if body.as_object().is_none_or(|v| {
            v.keys()
                .any(|k| !matches!(k.as_str(), "url" | "input" | "filters" | "revision"))
        }) {
            return Err(INVALID);
        }
        if !id.is_empty() && body["revision"].as_i64() != Some(version) {
            return Err(Failure(Status::CONFLICT, String::new()));
        }
        let destination =
            url::Url::parse(body["url"].as_str().ok_or(INVALID)?).map_err(|_| INVALID)?;
        if !remote_http::public_url(&destination) {
            return Err(INVALID);
        }
        let input = input.input(body["input"].clone()).map_err(|_| INVALID)?;
        let filters = body.get("filters").cloned().unwrap_or_else(|| json!({}));
        let mut schema = openapi["webhooks"][name]["post"]["x-trellis-filters"].clone();
        schema["components"] = openapi["components"].clone();
        let validator = jsonschema::validator_for(&schema).map_err(|_| UNAVAILABLE)?;
        if !validator.is_valid(&filters) {
            return Err(INVALID);
        }
        let create = id.is_empty();
        let id = if create {
            IdKind::HookSubscription.generate()
        } else {
            id.to_owned()
        };
        let request = json!({"subscriber":owner,"workspace":tid,"subscriptionId":id,"revision":(version+1).to_string(),"input":input,"filters":filters});
        let mut proposal = json!({
            "mount": m.id, "api": m.api, "generation": m.generation, "native": mapping.api,
            "decision": decision, "url": destination.as_str(),
            "key": key, "approval": approval, "request": request, "revision": self.revision
        });
        let result = self.workspace.decide(&proposal, false, &request).await?;
        let constraints = &result["constraints"];
        if result["allow"] != true || !validator.is_valid(constraints) {
            return Err(FORBIDDEN);
        }
        let mut combined = filters.as_object().ok_or(INVALID)?.clone();
        for (k, v) in constraints.as_object().ok_or(BAD_REPLY)? {
            if combined
                .insert(k.clone(), v.clone())
                .is_some_and(|old| old != *v)
            {
                return Err(FORBIDDEN);
            }
        }
        proposal["constraints"] = constraints.clone();
        proposal["filters"] = Value::Object(combined);
        let issued = url != destination.as_str();
        let sealed = if issued {
            Some(store.seal_bytes("outgoing", &id, &secret)?)
        } else {
            None
        };
        let mut tx = store.pool().begin().await?;
        if self.owner(&mut tx, decision, &mapping.api).await? != (key, owner.clone(), approval) {
            return Err(FORBIDDEN);
        }
        if create {
            sqlx::query("SELECT FROM trellis_platform.principals WHERE principal_id=$1 FOR NO KEY UPDATE").bind(&owner).execute(&mut *tx).await?;
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trellis_platform.hook_destinations
                                             WHERE tenant_id=$1 AND subscriber=$2 AND disabled_at IS NULL")
                .bind(tid)
                .bind(&owner)
                .fetch_one(&mut *tx)
                .await?;
            if n >= 100 {
                return Err(LIMITED);
            }
            let (source, epoch) = mapping.allocate(&mut tx, tid, i64::MAX).await?;
            sqlx::query("INSERT INTO trellis_platform.hook_destinations
                         (tenant_id,subscription_id,source_id,epoch,first_sequence,api_id,generation,revision,hook,
                           filters,
                         url,approved_by,created_at,subscriber,proposal,proposed_key,verify_due,verified)
                         VALUES($1,$2,$3,$4,9223372036854775807,$5,$6,$7,$8,'{}',$9,$10,$11,$10,$12,$13,$11,false)")
                .bind(tid)
                .bind(&id)
                .bind(source)
                .bind(epoch)
                .bind(&m.api)
                .bind(m.generation)
                .bind(self.revision)
                .bind(name)
                .bind(destination.as_str())
                .bind(&owner)
                .bind(now)
                .bind(proposal)
                .bind(sealed)
                .execute(&mut *tx)
                .await?;
        } else if sqlx::query("UPDATE trellis_platform.hook_destinations SET proposal=$4,proposed_key=$5,verify_due=$6,verifying=NULL
                               WHERE tenant_id=$1 AND subscription_id=$2 AND version=$3 AND disabled_at IS NULL
                                 AND verified")
            .bind(tid)
            .bind(&id)
            .bind(version)
            .bind(proposal)
            .bind(sealed)
            .bind(now)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            != 1
        {
            return Err(Failure(Status::CONFLICT, String::new()));
        }
        tx.commit().await?;
        store.wake_outgoing();
        let mut result =
            json!({"subscriptionId":id,"statusUrl":status_url(&id),"revision":version.max(1)});
        if issued {
            result["signingSecret"] = json!(URL_SAFE_NO_PAD.encode(secret));
        }
        Ok((Status::ACCEPTED, Json(result)).into_response())
    }
}
