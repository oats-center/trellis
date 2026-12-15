//! Public HTTP dispatch shares the installation listener, workspace connections,
//! request proof and certified reply path with native Trellis.
mod admission;
mod customer;

use super::{postgres::text_digest, AuthError, PostgresAuthorizationStore as Store};
use crate::{
    http_failure,
    platform::webhooks::limits::{BoundedLru, Limits},
    supervisor::RuntimeError,
    tenant_cells::TenantCells,
};
use admission::{Admission, Context};
use axum::{
    body::to_bytes,
    extract::{ConnectInfo, Request, State},
    http::{header, HeaderValue, Method, StatusCode as Status},
    response::{IntoResponse, Response},
    routing::any,
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::json;
use sqlx::Row;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use trellis_idl::{
    http::{BindError, PreparedHttpApi},
    ActionKind,
};
use trellis_protocol::{
    model::{parse_id, parse_token, IdKind, TokenKind},
    ApiSurfaceKind, CatalogActionIdentity, PermissionAction,
};
use trellis_rs::client::{CertifiedCall, SessionAuth, TrellisClientError};

#[derive(Clone)]
pub(super) struct Workspace {
    pub(super) store: Arc<Store>,
    pub(super) nats: async_nats::Client,
    pub(super) material: async_nats::jetstream::kv::Store,
}

pub(super) struct Dispatcher {
    auth: SessionAuth,
    runtime_id: String,
    principal: String,
    contexts: Cache<Context>,
}
impl Dispatcher {
    pub(super) fn new() -> Result<Self, AuthError> {
        let mut random = [0; 48];
        getrandom::fill(&mut random).map_err(|_| AuthError::Unavailable)?;
        let auth = SessionAuth::from_seed_base64url(&URL_SAFE_NO_PAD.encode(&random[..32]))
            .map_err(|_| AuthError::Unavailable)?;

        Ok(Self {
            auth,
            runtime_id: URL_SAFE_NO_PAD.encode(&random[32..]),
            principal: IdKind::InstancePrincipal.generate(),
            contexts: Mutex::new(BoundedLru::new(2048)),
        })
    }
}

impl Workspace {
    async fn certified_call<'a>(
        &'a self,
        context: &'a Arc<Context>,
        created: bool,
        request_id: String,
        deadline: Instant,
    ) -> Result<CertifiedCall<'a>, AuthError> {
        let workspace = self;
        let scope = &context.scope;
        if created {
            workspace
                .store
                .publish_issuer_chain(&workspace.material)
                .await?;
            workspace
                .store
                .publish_verification_material(
                    &workspace.material,
                    "catalog",
                    &context.api.catalog_snapshot_digest,
                )
                .await?;
            workspace
                .store
                .publish_verification_material(&workspace.material, "http", &context.digest)
                .await?;
            let mut cache = workspace
                .store
                .dispatcher
                .contexts
                .lock()
                .map_err(|_| AuthError::Unavailable)?;
            *cache.get_or_insert_with(context.fingerprint.clone(), || context.clone()) =
                context.clone();
        }
        if context.expires <= crate::clock::unix_now() {
            return Err(AuthError::Unavailable);
        }
        Ok(CertifiedCall {
            nats: &workspace.nats,
            auth: &workspace.store.dispatcher.auth,
            owner: &context.owner,
            authority_digest: &context.digest,
            api: &context.api,
            action: &scope.action,
            expected_deployment_id: scope.deployment_id.as_deref(),
            subject: scope
                .subject(&context.api.api_id)
                .map_err(|_| AuthError::Unavailable)?,
            request_id,
            deadline,
            max_reply_bytes: 1024 * 1024,
        })
    }
}

#[derive(Clone)]
struct Mount {
    id: String,
    api: String,
    generation: i64,
    version: i64,
}

type Cache<T> = Mutex<BoundedLru<String, Arc<T>>>;
struct Bridge {
    root: Workspace,
    cells: TenantCells,
    origin: String,
    routes: Cache<PreparedHttpApi>,
    limits: Limits,
    concurrency: Cache<Semaphore>,
}

pub(in crate::platform) fn router(
    store: Arc<Store>,
    nats: async_nats::Client,
    material: async_nats::jetstream::kv::Store,
    cells: TenantCells,
    origin: String,
) -> Result<Router, RuntimeError> {
    let bridge = Arc::new(Bridge {
        root: Workspace {
            store,
            nats,
            material,
        },
        cells,
        origin,
        routes: Mutex::new(BoundedLru::new(128)),
        limits: Limits::default(),
        concurrency: Mutex::new(BoundedLru::new(32768)),
    });
    Ok(Router::new()
        .route("/api", any(handle))
        .route("/api/", any(handle))
        .route("/api/{*path}", any(handle))
        .with_state(bridge))
}

struct Failure(Status, String);
const UNAVAILABLE: Failure = Failure(Status::SERVICE_UNAVAILABLE, String::new());
const MISSING: Failure = Failure(Status::NOT_FOUND, String::new());
const INVALID: Failure = Failure(Status::BAD_REQUEST, String::new());
const BAD_REPLY: Failure = Failure(Status::BAD_GATEWAY, String::new());
const FORBIDDEN: Failure = Failure(Status::FORBIDDEN, String::new());
const UNAUTHORIZED: Failure = Failure(Status::UNAUTHORIZED, String::new());
const LIMITED: Failure = Failure(Status::TOO_MANY_REQUESTS, String::new());

impl From<AuthError> for Failure {
    fn from(e: AuthError) -> Self {
        match e {
            AuthError::Retired => UNAUTHORIZED,
            AuthError::Denied => FORBIDDEN,
            AuthError::Conflict(_) => Self(Status::CONFLICT, String::new()),
            AuthError::Invalid(_) => INVALID,
            AuthError::ResourceLimit => LIMITED,
            AuthError::NotFound(name) if name == "deployment" => Self(Status::GONE, String::new()),
            AuthError::NotFound(_) => MISSING,
            _ => {
                http_failure::record("HTTP authorization unavailable", e);
                UNAVAILABLE
            }
        }
    }
}

async fn handle(
    State(bridge): State<Arc<Bridge>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request,
) -> Response {
    let request_id = IdKind::Request.generate();
    if let Some(scope) = http_failure::current() {
        let _ = scope.request_id.set(request_id.clone());
    }
    let mut cors = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    let result = tokio::time::timeout_at(
        deadline.into(),
        bridge.dispatch(peer, request, &request_id, deadline, &mut cors),
    )
    .await
    .unwrap_or_else(|_| Err(Failure(Status::GATEWAY_TIMEOUT, "timeout".into())));
    let mut response = match result {
        Ok(response) => response,
        Err(Failure(status, mut code)) => {
            let message = status.canonical_reason().unwrap_or("Request failed");
            if code.is_empty() {
                code = message.to_ascii_lowercase().replace(' ', "_");
            }
            if status.is_server_error() {
                http_failure::reference(&code);
            }
            let mut r = (
                status,
                Json(json!({"code":code,"message":message,"requestId":request_id})),
            )
                .into_response();
            if status == Status::TOO_MANY_REQUESTS {
                r.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            }
            r
        }
    };
    let headers = response.headers_mut();
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(origin) = cors {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("Location, Retry-After, Trellis-Reference"),
        );
    }
    response
}

impl Bridge {
    fn take(
        &self,
        class: &str,
        id: &str,
        rate: u64,
        slots: usize,
    ) -> Result<OwnedSemaphorePermit, Failure> {
        if !self.limits.take((class.into(), id.into()), rate, rate) {
            return Err(LIMITED);
        }
        self.concurrency
            .lock()
            .map_err(|_| UNAVAILABLE)?
            .get_or_insert_with(format!("{class}:{id}"), || Arc::new(Semaphore::new(slots)))
            .clone()
            .try_acquire_owned()
            .map_err(|_| LIMITED)
    }

    async fn dispatch(
        self: &Arc<Self>,
        peer: SocketAddr,
        request: Request,
        request_id: &str,
        deadline: Instant,
        cors: &mut Option<HeaderValue>,
    ) -> Result<Response, Failure> {
        let _global = self.take("listener", "", 1000, 256)?;
        let _source = self.take("client", &peer.ip().to_canonical().to_string(), 100, 16)?;
        let (parts, body) = request.into_parts();
        let (segment, rest) = parts
            .uri
            .path()
            .strip_prefix("/api/")
            .and_then(|p| p.split_once('/'))
            .ok_or(MISSING)?;
        if segment.is_empty() || segment.len() > 128 || segment.contains('%') {
            return Err(MISSING);
        }
        let path = format!("/{rest}");
        let row = sqlx::query("SELECT m.tenant_id,m.mount_id,m.api_id,m.generation,m.revision,m.version,m.origins,m.starts_enabled
                               FROM trellis_platform.http_mounts m JOIN trellis_platform.tenants t USING(tenant_id)
                               WHERE m.segment=$1 AND m.enabled AND t.state='active'")
            .bind(segment)
            .fetch_optional(self.root.store.pool())
            .await
            .map_err(AuthError::from)?
            .ok_or(MISSING)?;
        let tid: String = row.get("tenant_id");
        let mount = Mount {
            id: row.get("mount_id"),
            api: row.get("api_id"),
            generation: row.get("generation"),
            version: row.get("version"),
        };
        let _tenant = self.take("tenant", &tid, 500, 128)?;
        let _mount = self.take("mount", &mount.id, 250, 64)?;
        if let Some(origin) = parts.headers.get(header::ORIGIN) {
            let value = origin.to_str().map_err(|_| FORBIDDEN)?;
            if parts.headers.get_all(header::ORIGIN).iter().count() != 1 {
                return Err(FORBIDDEN);
            }
            if value != self.origin
                && !row
                    .get::<Vec<String>, _>("origins")
                    .iter()
                    .any(|o| o == value)
            {
                return Err(FORBIDDEN);
            }
            *cors = Some(origin.clone());
        }
        let workspace = if tid == self.root.store.tenant_id() {
            self.root.clone()
        } else {
            let cell = self.cells.get(&tid).ok_or(UNAVAILABLE)?;
            Workspace {
                store: cell.store.clone(),
                nats: cell.nats.clone(),
                material: cell.material.clone(),
            }
        };
        let revision: i64 = row.get("revision");
        let cache_key = format!("{tid}:{}:{}:{revision}", mount.api, mount.generation);
        let cached = self
            .routes
            .lock()
            .map_err(|_| UNAVAILABLE)?
            .get_mut(&cache_key)
            .cloned();
        let routes = if let Some(routes) = cached {
            routes
        } else {
            let evidence: String = sqlx::query_scalar("SELECT evidence FROM trellis_platform.http_revisions WHERE tenant_id=$1 AND api_id=$2 AND generation=$3
                   AND revision=$4")
                .bind(&tid)
                .bind(&mount.api)
                .bind(mount.generation)
                .bind(revision)
                .fetch_one(workspace.store.pool())
                .await
                .map_err(AuthError::from)?;
            let id = mount.api.clone();
            let routes = tokio::task::spawn_blocking(move || {
                let graph = trellis_idl::compile_evidence(
                    serde_json::from_str(&evidence).map_err(|_| UNAVAILABLE)?,
                )
                .map_err(|_| UNAVAILABLE)?;
                let declaration = graph
                    .root_package()
                    .http_apis()
                    .keys()
                    .find(|a| a.as_str() == id)
                    .ok_or(UNAVAILABLE)?;
                PreparedHttpApi::new(graph.clone(), declaration)
                    .map(Arc::new)
                    .map_err(|_| UNAVAILABLE)
            })
            .await
            .map_err(|_| UNAVAILABLE)??;
            self.routes
                .lock()
                .map_err(|_| UNAVAILABLE)?
                .get_or_insert_with(cache_key, || routes)
                .clone()
        };
        let preflight = parts.method == Method::OPTIONS;
        let method = if preflight {
            if cors.is_none() {
                return Err(FORBIDDEN);
            }
            parts
                .headers
                .get(header::ACCESS_CONTROL_REQUEST_METHOD)
                .ok_or(INVALID)?
                .to_str()
                .map_err(|_| INVALID)?
        } else {
            parts.method.as_str()
        };
        if preflight {
            for headers in parts
                .headers
                .get_all(header::ACCESS_CONTROL_REQUEST_HEADERS)
            {
                if headers.to_str().map_err(|_| INVALID)?.split(',').any(|h| {
                    !matches!(
                        h.trim().to_ascii_lowercase().as_str(),
                        "authorization" | "content-type"
                    )
                }) {
                    return Err(FORBIDDEN);
                }
            }
            return Ok((
                Status::NO_CONTENT,
                [
                    (header::ACCESS_CONTROL_ALLOW_METHODS, method),
                    (
                        header::ACCESS_CONTROL_ALLOW_HEADERS,
                        "Authorization, Content-Type",
                    ),
                ],
            )
                .into_response());
        }
        let verifier = if let Some(header) = parts.headers.get(header::AUTHORIZATION) {
            let (scheme, token) = header
                .to_str()
                .map_err(|_| UNAUTHORIZED)?
                .split_once(' ')
                .ok_or(UNAUTHORIZED)?;
            if !scheme.eq_ignore_ascii_case("bearer")
                || parts.headers.get_all(header::AUTHORIZATION).iter().count() != 1
            {
                return Err(UNAUTHORIZED);
            }
            parse_token(token, TokenKind::HttpBearer).map_err(|_| UNAUTHORIZED)?;
            Some(text_digest(token))
        } else {
            None
        };
        let bytes = to_bytes(body, 1024 * 1024)
            .await
            .map_err(|_| Failure(Status::PAYLOAD_TOO_LARGE, String::new()))?;
        if !bytes.is_empty()
            && !parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| {
                    v.split(';')
                        .next()
                        .unwrap_or_default()
                        .trim()
                        .eq_ignore_ascii_case("application/json")
                })
        {
            return Err(Failure(Status::UNSUPPORTED_MEDIA_TYPE, String::new()));
        }
        if let Some(target) = rest.strip_prefix("_trellis/hooks/") {
            if let Some(scope) = http_failure::current() {
                let _ = scope
                    .bridge_route
                    .set("/api/{mount}/_trellis/hooks/{hook}/subscriptions/{id}".into());
            }
            let verifier = verifier.ok_or(UNAUTHORIZED)?;
            let _slot = self.take("subscription", &verifier, 10, 4)?;
            return customer::Control {
                mount,
                revision,
                workspace,
                verifier,
            }
            .run(method, segment, target, &bytes, parts.uri.query())
            .await;
        }
        let mut control = None;
        let mut matched = if let Some(reference) = rest.strip_prefix("_trellis/operations/") {
            let fields = reference.split('/').collect::<Vec<_>>();
            let [service, operation, deployment, id] = fields.as_slice() else {
                return Err(MISSING);
            };
            let decode = |s: &str| {
                String::from_utf8(URL_SAFE_NO_PAD.decode(s).map_err(|_| INVALID)?)
                    .map_err(|_| INVALID)
            };
            let service = decode(service)?;
            let operation = decode(operation)?;
            parse_id(id, &[IdKind::Operation]).map_err(|_| INVALID)?;
            parse_id(deployment, &[IdKind::ServiceDeployment]).map_err(|_| INVALID)?;
            if !matches!(method, "GET" | "DELETE") {
                return Err(Failure(Status::METHOD_NOT_ALLOWED, String::new()));
            }
            control = Some((service, (*deployment).to_owned(), (*id).to_owned()));
            routes.control(&operation).ok_or(MISSING)?
        } else {
            routes.select(method, &path).map_err(|e| match e {
                BindError::Invalid => INVALID,
                BindError::NotFound => MISSING,
                BindError::MethodNotAllowed => Failure(Status::METHOD_NOT_ALLOWED, String::new()),
            })?
        };
        let template = if control.is_some() {
            "/_trellis/operations/{service}/{operation}/{deploymentId}/{id}"
        } else {
            matched.template()
        }
        .to_owned();
        if let Some(scope) = http_failure::current() {
            let _ = scope.bridge_route.set(format!("/api/{{mount}}{template}"));
        }
        let route = matched.route().clone();
        let operation = route.action.kind == ActionKind::Operation;
        if operation && control.is_none() && !row.get::<bool, _>("starts_enabled") {
            return Err(MISSING);
        }
        if verifier.is_none() && !route.anonymous {
            return Err(UNAUTHORIZED);
        }
        let (direction, payload) = if let Some((_, _, id)) = &control {
            if !bytes.is_empty() || parts.uri.query().is_some() {
                return Err(INVALID);
            }
            let (direction, action) = if method == "GET" {
                (PermissionAction::Observe, "get")
            } else {
                (PermissionAction::Cancel, "cancel")
            };
            (direction, json!({"action":action,"operationId":id}))
        } else {
            let input = matched
                .input(parts.uri.query(), &bytes)
                .map_err(|_| INVALID)?;
            if operation {
                (
                    PermissionAction::Invoke,
                    json!({"invocationId":IdKind::Operation.generate(),"input":input}),
                )
            } else {
                (PermissionAction::Call, input)
            }
        };
        let admission = Arc::new(Admission {
            decision: false,
            mount,
            api: route.api.to_string(),
            verifier,
            anonymous: route.anonymous,
            action: CatalogActionIdentity {
                kind: if operation {
                    ApiSurfaceKind::Operation
                } else {
                    ApiSurfaceKind::Rpc
                },
                name: route.action.name.clone(),
                direction,
            },
            deployment: control.as_ref().map(|(_, d, _)| d.clone()),
        });
        let (context, created) = workspace
            .store
            .transaction("http.admit", |tx| {
                let (admission, workspace) = (admission.clone(), workspace.clone());
                Box::pin(async move { admission.check(tx, &workspace).await })
            })
            .await?;
        let scope = &context.scope;
        let _key = self.take(
            "caller",
            scope.key_id.as_deref().unwrap_or(&context.principal),
            100,
            24,
        )?;
        let call = workspace
            .certified_call(&context, created, request_id.into(), deadline)
            .await?;
        if let Some(key) = scope.key_id.as_ref() {
            workspace
                .store
                .note_http_use(&tid, key, crate::clock::unix_now());
        }
        let result = call.send(&payload).await;
        tracing::debug!(
            request_id,
            tenant_id = tid,
            route = template,
            principal_id = context.principal,
            key_id = scope.key_id,
            ok = result.is_ok(),
            "HTTP call completed"
        );
        let mut value = result.map_err(|error| match error {
            TrellisClientError::Timeout => Failure(
                Status::GATEWAY_TIMEOUT,
                if operation && control.is_none() {
                    "operation_start_unknown"
                } else {
                    "timeout"
                }
                .into(),
            ),
            TrellisClientError::RpcError(error) => {
                let name = error.error_type().unwrap_or_default();
                if operation && name == "OperationNotFoundError" {
                    return MISSING;
                }
                let name = name.rsplit("::").next().unwrap_or_default();
                if let Some(status) = route.errors.get(name) {
                    Failure(
                        Status::from_u16(*status).unwrap_or(Status::INTERNAL_SERVER_ERROR),
                        name.into(),
                    )
                } else {
                    http_failure::record("unmapped HTTP error", name);
                    Failure(Status::INTERNAL_SERVER_ERROR, "unmapped_error".into())
                }
            }
            e => {
                http_failure::record("HTTP transport unavailable", e);
                UNAVAILABLE
            }
        })?;
        if operation && value["kind"] == "error" {
            return Err(match value["error"]["type"].as_str() {
                Some("OperationNotFoundError") => MISSING,
                Some("OperationAlreadyTerminalError" | "OperationAlreadyExistsError") => {
                    Failure(Status::CONFLICT, String::new())
                }
                _ => Failure(Status::INTERNAL_SERVER_ERROR, "unmapped_error".into()),
            });
        }
        let status = Status::from_u16(route.status).map_err(|_| BAD_REPLY)?;
        if !operation {
            let output = matched.output(value).map_err(|_| BAD_REPLY)?;
            return Ok(if status == Status::NO_CONTENT {
                status.into_response()
            } else {
                (status, Json(output)).into_response()
            });
        }
        let (id, location) = if let Some((_, _, id)) = control {
            if value["kind"] != "snapshot" {
                return Err(BAD_REPLY);
            }
            (id, None)
        } else {
            if value["kind"] != "accepted" {
                return Err(BAD_REPLY);
            }
            let r = &value["ref"];
            let string = |key: &str| r[key].as_str().ok_or(BAD_REPLY);
            let (id, deployment, service, operation) = (
                string("id")?,
                string("deploymentId")?,
                string("service")?,
                string("operation")?,
            );
            parse_id(id, &[IdKind::Operation]).map_err(|_| BAD_REPLY)?;
            parse_id(deployment, &[IdKind::ServiceDeployment]).map_err(|_| BAD_REPLY)?;
            if operation != format!("{}:operation:{}", route.api, route.action.name) {
                return Err(BAD_REPLY);
            }
            let location = format!(
                "/api/{segment}/_trellis/operations/{}/{}/{deployment}/{id}",
                URL_SAFE_NO_PAD.encode(service),
                URL_SAFE_NO_PAD.encode(operation)
            );
            (id.into(), Some(location))
        };
        let snapshot = &mut value["snapshot"];
        let mut body = json!({
            "id": id,
            "revision": snapshot["revision"].as_u64().ok_or(BAD_REPLY)?,
            "state": snapshot["state"].as_str().ok_or(BAD_REPLY)?
        });
        if let Some(output) = snapshot.get_mut("output") {
            body["output"] = matched.output(output.take()).map_err(|_| BAD_REPLY)?;
        }
        if let Some(progress) = snapshot.get_mut("progress") {
            body["progress"] = matched.progress(progress.take()).map_err(|_| BAD_REPLY)?;
        }
        if let Some(error) = snapshot.get("error") {
            let code = error["type"]
                .as_str()
                .filter(|s| route.errors.contains_key(*s))
                .unwrap_or("unmapped_error");
            body["error"] =
                json!({"code":code,"message":"Operation failed","requestId":request_id});
        }
        Ok(if let Some(location) = location {
            (status, [(header::LOCATION, location)], Json(body)).into_response()
        } else {
            Json(body).into_response()
        })
    }
}
