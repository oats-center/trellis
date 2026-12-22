use async_nats::header::HeaderMap;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, Stream, StreamExt};

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;

use serde_json::{Map, Value};
use tracing::Instrument as _;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use super::error::merge_context;
use super::{AuthenticatedRouter, RequestContext, RequestValidator, Router, ServerError};
use crate::telemetry::instruments::{self, DurationFamily, UpDownFamily};
use crate::telemetry::lifecycle::Observation;
use crate::telemetry::propagation;
use crate::telemetry::KeyValue;

/// Decoded request message consumed by the host dispatcher.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(InboundRequest), "`.")]
pub struct InboundRequest {
    #[doc = concat!("The `", stringify!(subject), "` value.")]
    pub subject: String,
    #[doc = concat!("The `", stringify!(payload), "` value.")]
    pub payload: Bytes,
    #[doc = concat!("The `", stringify!(reply_to), "` value.")]
    pub reply_to: Option<String>,
    #[doc = concat!("The `", stringify!(context), "` value.")]
    pub context: RequestContext,
}

/// Outbound response message emitted by the host dispatcher.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(OutboundReply), "`.")]
pub struct OutboundReply {
    #[doc = concat!("The `", stringify!(reply_to), "` value.")]
    pub reply_to: String,
    #[doc = concat!("The `", stringify!(payload), "` value.")]
    pub payload: Bytes,
    #[doc = concat!("The `", stringify!(is_error), "` value.")]
    pub is_error: bool,
}

pub type ResponseStream = Pin<Box<dyn Stream<Item = Result<Bytes, ServerError>> + Send>>;

#[doc = concat!("Public Trellis value set `", stringify!(HandlerResponse), "`.")]
pub enum HandlerResponse {
    Frames(Vec<Bytes>),
    Error(Bytes),
    /// One verified live reservation ready to hand to the connection manager.
    ///
    /// The request loop publishes exactly one signed offer for this response;
    /// it never enters an infinite reply loop. A finite-dispatch handler that
    /// cannot hand ownership to a live manager fails closed instead of
    /// collecting an endless stream into a vector.
    LivePrepared(Box<LivePreparedResponse>),
}

/// One prepared live reservation produced by a live-capable route.
pub struct LivePreparedResponse {
    /// Signed offer body published as the one finite opening reply, or the
    /// signed `open-error` when the provider refused to reserve a session.
    pub offer: Bytes,
    /// Provider proof headers that authenticate the offer's exact bytes.
    pub headers: async_nats::HeaderMap,
    /// The connection's live manager that now owns the reservation.
    pub manager: std::sync::Arc<crate::live::manager::LiveSessionManager>,
    /// The exact accepted opening request this offer answers.
    pub request_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(ErrorAnnotationContext), "`.")]
pub struct ErrorAnnotationContext {
    request_id: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    service: Option<String>,
    contract_id: Option<String>,
    contract_digest: Option<String>,
    method: Option<String>,
    live: Option<String>,
    operation: Option<String>,
    caller_principal: Option<String>,
    caller_session: Option<String>,
}

impl ErrorAnnotationContext {
    /// Record the authenticated caller once dispatch has verified it, and the
    /// server span's trace when the caller sent none. Only the log uses the
    /// caller; replies never repeat it.
    fn after_dispatch(
        &mut self,
        verified: Option<crate::client::VerifiedAuthorizationRequest>,
        span: Option<&tracing::Span>,
    ) {
        if let Some(request) = verified {
            let caller = request.caller();
            self.caller_principal = Some(caller.principal_id.clone());
            self.caller_session = Some(caller.authorization_session_id.clone());
        }
        if let Some(span) = span {
            let context = span.context();
            let active = opentelemetry::trace::TraceContextExt::span(&context);
            let ids = active.span_context();
            if ids.is_valid() {
                self.trace_id = Some(ids.trace_id().to_string());
                self.span_id = Some(ids.span_id().to_string());
            }
        }
    }

    fn from_request<H>(subject: &str, context: &RequestContext, handler: &H) -> Self
    where
        H: RequestHandler + ?Sized,
    {
        let mut annotations = Self {
            request_id: context.request_id.clone(),
            trace_id: context
                .traceparent
                .as_deref()
                .and_then(trace_id_from_traceparent)
                .map(ToString::to_string),
            service: handler.handler_service_name().map(ToString::to_string),
            contract_id: handler.handler_contract_id().map(ToString::to_string),
            contract_digest: handler.handler_contract_digest().map(ToString::to_string),
            ..Self::default()
        };

        annotations.set_surface(subject);
        annotations
    }

    fn context_map(&self) -> Map<String, Value> {
        let mut context = Map::new();
        insert_string(&mut context, "requestId", self.request_id.as_deref());
        insert_string(&mut context, "service", self.service.as_deref());
        insert_string(&mut context, "contractId", self.contract_id.as_deref());
        insert_string(
            &mut context,
            "contractDigest",
            self.contract_digest.as_deref(),
        );
        insert_string(&mut context, "method", self.method.as_deref());
        insert_string(&mut context, "live", self.live.as_deref());
        insert_string(&mut context, "operation", self.operation.as_deref());
        context
    }

    fn trace_id(&self) -> Option<&str> {
        self.trace_id.as_deref()
    }

    fn set_surface(&mut self, subject: &str) {
        if let Some(method) = surface_key(subject, "rpc") {
            self.method = Some(method.to_string());
        } else if let Some(live) = surface_key(subject, "live") {
            self.live = Some(live.to_string());
        } else if let Some(live) = surface_key(subject, "lives") {
            self.live = Some(live.to_string());
        } else if let Some(operation) = surface_key(subject, "operations") {
            self.operation = Some(trim_operation_control(operation).to_string());
        } else if let Some(operation) = surface_key(subject, "op") {
            self.operation = Some(trim_operation_control(operation).to_string());
        }
    }
}

/// Async request handler trait used by host request loops.
pub trait RequestHandler: Send + Sync {
    /// Authenticate exact finite reply bytes against the verified opening and certified provider.
    /// Unverified requests must never receive a reflected application reply.
    fn reply_headers<'a>(
        &'a self,
        _context: &'a RequestContext,
        _request_payload: &'a [u8],
        _reply: &'a OutboundReply,
    ) -> BoxFuture<'a, Result<HeaderMap, ServerError>> {
        Box::pin(async {
            Err(ServerError::Internal(
                "request handler has no certified reply signer".into(),
            ))
        })
    }
    fn handler_service_name(&self) -> Option<&str> {
        None
    }

    fn handler_contract_id(&self) -> Option<&str> {
        None
    }

    fn handler_contract_digest(&self) -> Option<&str> {
        None
    }

    /// Bounded registered route token for one inbound subject, when routed.
    ///
    /// The token is interned at registration; it is never parsed from the
    /// request subject, and unrecognized input reports `_unknown`.
    fn route_token(&self, _subject: &str) -> Option<&'static str> {
        None
    }

    /// Declared API identity and method for tracing a registered RPC.
    /// Implementations must never return a client-supplied subject as a method.
    fn rpc_identity(&self, _subject: &str) -> Option<(&str, &str)> {
        None
    }

    /// Whether one inbound subject is a registered unary request/reply RPC.
    ///
    /// Handlers backed by a router answer from the registered surface kind so a
    /// Live or Operation route is never a unary request. Other handlers default
    /// to their declared route token, which is request/reply by construction.
    fn is_unary_rpc_route(&self, subject: &str) -> bool {
        self.route_token(subject).is_some()
    }

    /// Whether one inbound subject is a registered live observation route.
    ///
    /// The no-reflection admission rule is selected from the registered route
    /// surface, never from attacker-controlled payload bytes.
    fn is_live_route(&self, _subject: &str) -> bool {
        false
    }

    fn handle<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Bytes, ServerError>>;

    fn handle_frames<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, ServerError>> {
        Box::pin(async move {
            match self.handle_response(subject, payload, context).await? {
                HandlerResponse::Frames(frames) => Ok(frames),
                HandlerResponse::Error(payload) => Ok(vec![payload]),
                HandlerResponse::LivePrepared(_) => Err(ServerError::Internal(
                    "a live response requires a live owner and cannot be collected".to_owned(),
                )),
            }
        })
    }

    fn handle_response<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<HandlerResponse, ServerError>> {
        Box::pin(async move {
            Ok(HandlerResponse::Frames(vec![
                self.handle(subject, payload, context).await?,
            ]))
        })
    }
}

impl RequestHandler for Router {
    fn reply_headers<'a>(
        &'a self,
        context: &'a RequestContext,
        request_payload: &'a [u8],
        reply: &'a OutboundReply,
    ) -> BoxFuture<'a, Result<HeaderMap, ServerError>> {
        Box::pin(self.sign_reply(context, request_payload, reply))
    }
    fn route_token(&self, subject: &str) -> Option<&'static str> {
        Router::route_token(self, subject)
    }

    fn rpc_identity(&self, subject: &str) -> Option<(&str, &str)> {
        Router::rpc_identity(self, subject)
    }

    fn is_unary_rpc_route(&self, subject: &str) -> bool {
        Router::is_unary_rpc_route(self, subject)
    }

    fn is_live_route(&self, subject: &str) -> bool {
        Router::is_live_route(self, subject)
    }

    fn handle<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
        Box::pin(async move { self.handle_request(subject, payload, context).await })
    }

    fn handle_frames<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, ServerError>> {
        Box::pin(async move { self.handle_request_frames(subject, payload, context).await })
    }

    fn handle_response<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<HandlerResponse, ServerError>> {
        Box::pin(async move {
            self.handle_request_response(subject, payload, context)
                .await
        })
    }
}

/// Forward every request-handler call through one shared handler, so overlapping
/// provider generations can dispatch into the same logical service core.
impl<T> RequestHandler for std::sync::Arc<T>
where
    T: RequestHandler + ?Sized,
{
    fn reply_headers<'a>(
        &'a self,
        context: &'a RequestContext,
        request_payload: &'a [u8],
        reply: &'a OutboundReply,
    ) -> BoxFuture<'a, Result<HeaderMap, ServerError>> {
        (**self).reply_headers(context, request_payload, reply)
    }
    fn handler_service_name(&self) -> Option<&str> {
        (**self).handler_service_name()
    }

    fn handler_contract_id(&self) -> Option<&str> {
        (**self).handler_contract_id()
    }

    fn handler_contract_digest(&self) -> Option<&str> {
        (**self).handler_contract_digest()
    }

    fn route_token(&self, subject: &str) -> Option<&'static str> {
        (**self).route_token(subject)
    }

    fn rpc_identity(&self, subject: &str) -> Option<(&str, &str)> {
        (**self).rpc_identity(subject)
    }

    fn is_unary_rpc_route(&self, subject: &str) -> bool {
        (**self).is_unary_rpc_route(subject)
    }

    fn is_live_route(&self, subject: &str) -> bool {
        (**self).is_live_route(subject)
    }

    fn handle<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
        (**self).handle(subject, payload, context)
    }

    fn handle_frames<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, ServerError>> {
        (**self).handle_frames(subject, payload, context)
    }

    fn handle_response<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<HandlerResponse, ServerError>> {
        (**self).handle_response(subject, payload, context)
    }
}

impl<V> RequestHandler for AuthenticatedRouter<V>
where
    V: RequestValidator + 'static,
{
    fn reply_headers<'a>(
        &'a self,
        context: &'a RequestContext,
        request_payload: &'a [u8],
        reply: &'a OutboundReply,
    ) -> BoxFuture<'a, Result<HeaderMap, ServerError>> {
        Box::pin(self.inner().sign_reply(context, request_payload, reply))
    }
    fn route_token(&self, subject: &str) -> Option<&'static str> {
        AuthenticatedRouter::route_token(self, subject)
    }

    fn rpc_identity(&self, subject: &str) -> Option<(&str, &str)> {
        self.inner().rpc_identity(subject)
    }

    fn is_unary_rpc_route(&self, subject: &str) -> bool {
        AuthenticatedRouter::is_unary_rpc_route(self, subject)
    }

    fn is_live_route(&self, subject: &str) -> bool {
        AuthenticatedRouter::is_live_route(self, subject)
    }

    fn handle<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
        Box::pin(async move { self.handle_request(subject, payload, context).await })
    }

    fn handle_frames<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, ServerError>> {
        Box::pin(async move { self.handle_request_frames(subject, payload, context).await })
    }

    fn handle_response<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
        context: RequestContext,
    ) -> BoxFuture<'a, Result<HandlerResponse, ServerError>> {
        Box::pin(async move {
            self.handle_request_response(subject, payload, context)
                .await
        })
    }
}

/// Decode one inbound NATS message into host request fields.
#[doc = concat!("Trellis API operation `", stringify!(decode_nats_request), "`.")]
/// Reads one W3C trace header only when exactly one valid value is present.
///
/// Absent, duplicated, or malformed values yield `None`, which makes the
/// request a new local root without rejecting the business request.
fn single_trace_header(message: &async_nats::Message, name: &str) -> Option<String> {
    let headers = message.headers.as_ref()?;
    let mut matching = headers
        .iter()
        .filter(|(key, _)| key.to_string().eq_ignore_ascii_case(name));
    let (_, values) = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    // Exactly one value must be present; duplicates within a repeated header
    // are rejected the same way as a repeated header name.
    let mut values = values.iter();
    let value = values.next()?.as_str().to_owned();
    if values.next().is_some() {
        return None;
    }
    if name == "traceparent" {
        crate::telemetry::propagation::validate_traceparent(&value).then_some(value)
    } else {
        crate::telemetry::propagation::validate_tracestate(&value).then_some(value)
    }
}

pub fn decode_nats_request(message: &async_nats::Message) -> InboundRequest {
    let subject = message.subject.to_string();
    let reply_to = message.reply.as_ref().map(ToString::to_string);
    let session_request = message.headers.as_ref().and_then(|headers| {
        let mut values = headers.get_all("Trellis-Session-Request");
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        serde_json::from_str::<trellis_protocol::SessionRequest>(value.as_str()).ok()
    });
    let session_key = None;
    let proof = message.headers.as_ref().and_then(|headers| {
        let mut values = headers.get_all("proof");
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        Some(value.as_str().to_owned())
    });
    let authorization_context = session_request
        .as_ref()
        .map(|request| request.authority_digest.clone());
    let iat = session_request.as_ref().map(|request| request.issued_at);
    let request_id = session_request
        .as_ref()
        .map(|request| request.request_id.clone());
    // Trace context is validated at the real carrier boundary while the
    // original header set is available: `HeaderMap::get` returns only the
    // first value, so duplicates must be rejected here rather than silently
    // selecting one.
    let traceparent = single_trace_header(message, "traceparent");
    let tracestate = single_trace_header(message, "tracestate");

    InboundRequest {
        subject: subject.clone(),
        payload: message.payload.clone(),
        reply_to: reply_to.clone(),
        context: RequestContext {
            live_authority: message.headers.as_ref().and_then(|headers| {
                use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
                if !subject.starts_with("live.v1.route.") {
                    return None;
                }
                let mut values = headers.get_all("trellis-live-authority");
                let value = values.next()?.as_str();
                if values.next().is_some() || value.len() > 32 * 1024 {
                    return None;
                }
                URL_SAFE_NO_PAD.decode(value).ok().map(Bytes::from)
            }),
            session_request,
            verified_opening: Default::default(),
            resuming: false,
            operation_progress: None,
            subject,
            session_key,
            proof,
            authorization_context,
            iat,
            request_id,
            required_capabilities: None,
            required_permission: None,
            reply_to: reply_to.clone(),
            caller: None,
            traceparent,
            tracestate,
            transport: Default::default(),
            // Route authorization mode is assigned by AuthenticatedRouter,
            // never by fields supplied in the inbound NATS message.
            ..Default::default()
        },
    }
}

/// Encode one successful handler payload for reply publishing.
#[doc = concat!("Trellis API operation `", stringify!(encode_success_reply), "`.")]
pub fn encode_success_reply(reply_to: String, payload: Bytes) -> OutboundReply {
    OutboundReply {
        reply_to,
        payload,
        is_error: false,
    }
}

/// Encode one failed handler result for reply publishing.
#[doc = concat!("Trellis API operation `", stringify!(encode_error_reply), "`.")]
pub fn encode_error_reply(reply_to: String, error: &ServerError) -> OutboundReply {
    encode_error_reply_with_context(reply_to, error, &ErrorAnnotationContext::default())
}

/// Encode one failed handler result as the caller's error reply, and log it.
///
/// One error ID is generated here and used in both the reply and the one log
/// line, so the reference a caller shows finds the line. The line also has the
/// request and trace IDs, the route, the caller and the error with its cause;
/// an unexpected failure's text stays in that line and never reaches the caller.
pub fn encode_error_reply_with_context(
    reply_to: String,
    error: &ServerError,
    annotations: &ErrorAnnotationContext,
) -> OutboundReply {
    const FALLBACK: &[u8] = br#"{"id":"unencodable","type":"UnexpectedError","message":"An unexpected error has occurred"}"#;
    let id = error_id();
    let (error_type, payload) = match error {
        ServerError::DeclaredRpc(declared) => (
            declared.error_type(),
            serde_json::to_vec(&declared.to_payload_with_context(
                id.clone(),
                annotations.context_map(),
                annotations.trace_id(),
            )),
        ),
        ServerError::SchemaValidation { issues } => (
            "SchemaValidationError",
            serde_json::to_vec(&issues_payload(
                &id,
                "SchemaValidationError",
                "Schema validation failed.",
                serde_json::to_value(issues).unwrap_or_default(),
                annotations,
            )),
        ),
        ServerError::Validation { issues } => (
            "ValidationError",
            serde_json::to_vec(&issues_payload(
                &id,
                "ValidationError",
                "Data validation failed.",
                serde_json::to_value(issues).unwrap_or_default(),
                annotations,
            )),
        ),
        _ => (
            "UnexpectedError",
            serde_json::to_vec(&UnexpectedPayload {
                id: &id,
                r#type: "UnexpectedError",
                message: "An unexpected error has occurred",
                trace_id: annotations.trace_id(),
                context: UnexpectedContext {
                    request_id: annotations.request_id.as_deref(),
                    service: annotations.service.as_deref(),
                    contract_id: annotations.contract_id.as_deref(),
                    contract_digest: annotations.contract_digest.as_deref(),
                    method: annotations.method.as_deref(),
                    live: annotations.live.as_deref(),
                    operation: annotations.operation.as_deref(),
                },
            }),
        ),
    };

    let route = annotations
        .method
        .as_deref()
        .or(annotations.live.as_deref())
        .or(annotations.operation.as_deref());
    let (code, cause) = match error {
        ServerError::DeclaredRpc(declared) => (declared.code(), declared.cause()),
        _ => (None, None),
    };
    macro_rules! log_failure {
        ($level:ident, $message:literal) => {
            tracing::$level!(
                error_id = %id,
                request_id = annotations.request_id.as_deref(),
                trace_id = annotations.trace_id(),
                span_id = annotations.span_id.as_deref(),
                route,
                service = annotations.service.as_deref(),
                caller_principal = annotations.caller_principal.as_deref(),
                caller_session = annotations.caller_session.as_deref(),
                error_type,
                code,
                %error,
                cause,
                $message,
            )
        };
    }
    // An unexpected failure is the service's own fault and an operator must
    // see it; a refusal or a declared outcome is the caller's to act on.
    let unexpected = match error {
        ServerError::DeclaredRpc(declared) => {
            declared.error_type() == "UnexpectedError"
                || declared.error_type().ends_with("::UnexpectedError")
        }
        _ => matches!(server_outcome(error), "error" | "unavailable"),
    };
    match error {
        _ if unexpected => log_failure!(error, "request failed"),
        ServerError::DeclaredRpc(_)
        | ServerError::SchemaValidation { .. }
        | ServerError::Validation { .. } => log_failure!(info, "request refused"),
        _ => log_failure!(warn, "request refused"),
    }

    OutboundReply {
        reply_to,
        payload: payload.map_or_else(|_| Bytes::from_static(FALLBACK), Bytes::from),
        is_error: true,
    }
}

fn issues_payload(
    id: &str,
    error_type: &str,
    message: &str,
    issues: Value,
    annotations: &ErrorAnnotationContext,
) -> Map<String, Value> {
    let mut payload = Map::new();
    payload.insert("id".to_string(), Value::String(id.to_owned()));
    payload.insert("type".to_string(), Value::String(error_type.to_owned()));
    payload.insert("message".to_string(), Value::String(message.to_owned()));
    payload.insert("issues".to_string(), issues);
    merge_context(&mut payload, annotations.context_map());
    if let Some(trace_id) = annotations.trace_id() {
        payload.insert("traceId".to_string(), Value::String(trace_id.to_string()));
    }
    payload
}

#[derive(serde::Serialize)]
struct UnexpectedPayload<'a> {
    id: &'a str,
    r#type: &'static str,
    message: &'static str,
    #[serde(rename = "traceId", skip_serializing_if = "Option::is_none")]
    trace_id: Option<&'a str>,
    context: UnexpectedContext<'a>,
}

#[derive(serde::Serialize)]
struct UnexpectedContext<'a> {
    #[serde(rename = "requestId", skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    service: Option<&'a str>,
    #[serde(rename = "contractId", skip_serializing_if = "Option::is_none")]
    contract_id: Option<&'a str>,
    #[serde(rename = "contractDigest", skip_serializing_if = "Option::is_none")]
    contract_digest: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    method: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<&'a str>,
}

fn insert_string(context: &mut Map<String, Value>, key: &str, value: Option<&str>) {
    if let Some(value) = value {
        context.insert(key.to_string(), Value::String(value.to_string()));
    }
}

fn surface_key<'a>(subject: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = subject.strip_prefix(prefix)?.strip_prefix('.')?;
    let (_version, key) = rest.split_once('.')?;
    if key.is_empty() {
        None
    } else {
        Some(key)
    }
}

fn trim_operation_control(operation: &str) -> &str {
    operation.strip_suffix(".control").unwrap_or(operation)
}

pub(super) fn trace_id_from_traceparent(traceparent: &str) -> Option<&str> {
    let mut parts = traceparent.split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some()
        || version.len() != 2
        || version == "ff"
        || trace_id.len() != 32
        || span_id.len() != 16
        || flags.len() != 2
        || !is_lower_hex(version)
        || !is_lower_hex(trace_id)
        || !is_lower_hex(span_id)
        || !is_lower_hex(flags)
        || trace_id.bytes().all(|byte| byte == b'0')
        || span_id.bytes().all(|byte| byte == b'0')
    {
        return None;
    }
    Some(trace_id)
}

fn is_lower_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// A new error reference: `ER` and a ULID, the same form the TypeScript SDK
/// uses, so an operator searches for every reference the same way.
pub(super) fn error_id() -> String {
    trellis_protocol::model::IdKind::ErrorReference.generate()
}

/// Outcome classification for one dispatched server request.
///
/// Typed error categories are used; human-readable messages are never parsed.
fn server_outcome(error: &ServerError) -> &'static str {
    match error {
        ServerError::DeclaredRpc(_) => "declared_error",
        ServerError::SchemaValidation { .. }
        | ServerError::Validation { .. }
        | ServerError::MissingHandler(_)
        | ServerError::MissingReply { .. }
        | ServerError::InvalidOperationControlAction { .. }
        | ServerError::OperationNotFound { .. }
        | ServerError::OperationAlreadyExists { .. }
        | ServerError::OperationInvalidId { .. }
        | ServerError::OperationMismatch { .. }
        | ServerError::OperationAlreadyTerminal { .. }
        | ServerError::OperationUnsupportedControl { .. }
        | ServerError::InvalidResourceBinding { .. }
        | ServerError::TransferObjectMissing { .. }
        | ServerError::InvalidTransferId { .. }
        | ServerError::TransferSequenceOutOfOrder { .. }
        | ServerError::TransferMissingEof { .. }
        | ServerError::TransferAlreadyComplete { .. }
        | ServerError::TransferExpired { .. }
        | ServerError::InvalidTransferExpiry { .. }
        | ServerError::InvalidTransferChunkSize { .. }
        | ServerError::MissingTransferHeader { .. }
        | ServerError::InvalidTransferHeader { .. }
        | ServerError::TransferObjectSizeMismatch { .. }
        | ServerError::StoreObjectTooLarge { .. }
        | ServerError::TransferObjectTooLarge { .. } => "invalid",
        ServerError::RequestDenied { .. }
        | ServerError::MissingSessionKey { .. }
        | ServerError::MissingProof { .. }
        | ServerError::MissingAuthorizationContext { .. }
        | ServerError::ReplyInboxMismatch { .. }
        | ServerError::TransferSessionMismatch { .. }
        | ServerError::TransferDigestMismatch { .. } => "denied",
        ServerError::StoreWaitTimeout { .. } => "timeout",
        ServerError::Json(_) => "error",
        ServerError::OperationCapacityExceeded { .. } => "rate_limited",
        ServerError::Internal(_)
        | ServerError::MissingResourceBinding { .. }
        | ServerError::ResourceUnavailable { .. }
        | ServerError::StoreCommitIndeterminate { .. } => "unavailable",
        ServerError::StoreWaitCanceled { .. }
        | ServerError::StoreWriteCancelled
        | ServerError::StoreReadCancelled
        | ServerError::TransferCancelled { .. } => "cancelled",
        _ => "error",
    }
}

/// Trace carrier pairs retained on one inbound request context.
fn trace_pairs(context: &RequestContext) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    if let Some(traceparent) = &context.traceparent {
        pairs.push(("traceparent".to_owned(), traceparent.clone()));
    }
    if let Some(tracestate) = &context.tracestate {
        pairs.push(("tracestate".to_owned(), tracestate.clone()));
    }
    pairs
}

/// One dispatched request's business outcome before error erasure.
///
/// Dispatch converts handler errors and panics into encoded error replies so
/// callers receive their exact payload. The observation must classify the
/// business result, not the envelope construction, so the typed outcome is
/// carried alongside the reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DispatchOutcome {
    /// The handler produced a response without a business error.
    Ok,
    /// The handler returned or panicked with an error category.
    Failed(&'static str),
}

impl DispatchOutcome {
    /// Bounded catalog value for the observation.
    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Failed(outcome) => outcome,
        }
    }
}

/// Runs one handler call and returns its business outcome with the result.
async fn dispatch_outcome<T>(
    call: impl std::future::Future<Output = Result<T, ServerError>>,
) -> (DispatchOutcome, Result<T, ServerError>) {
    match AssertUnwindSafe(call).catch_unwind().await {
        Ok(Ok(value)) => (DispatchOutcome::Ok, Ok(value)),
        Ok(Err(error)) => (DispatchOutcome::Failed(server_outcome(&error)), Err(error)),
        // A handler panic is an internal failure. The wire payload is
        // unchanged, but the observation must not classify it as an
        // unavailable dependency.
        Err(panic) => (
            DispatchOutcome::Failed("error"),
            Err(panic_to_server_error(panic)),
        ),
    }
}

/// One dispatched response ready for publication.
///
/// The unary server observation stays open until the reply is actually handed
/// to the transport, so a failed handoff is not recorded as a success. Stream
/// and live responses never carry the unary observation.
pub(crate) struct DispatchedResponse {
    pub(crate) context: RequestContext,
    pub(crate) request_payload: Bytes,
    pub(crate) reply_to: String,
    pub(crate) response: HandlerResponse,
    pub(crate) annotations: ErrorAnnotationContext,
    unary: Option<UnaryRequest>,
    pub(crate) outcome: DispatchOutcome,
}

/// Owns the unary span and counted observation across dispatch and reply handoff.
struct UnaryRequest {
    observation: Option<Observation>,
    span: tracing::Span,
}

impl UnaryRequest {
    fn start(
        context: &RequestContext,
        route: &'static str,
        identity: Option<(&str, &str)>,
    ) -> Self {
        let observation = Observation::start_counted(
            DurationFamily::RpcServer,
            UpDownFamily::RpcServerInflight,
            vec![KeyValue::new("trellis.route", route)],
            "cancelled",
        );
        let (api, method) = identity.unwrap_or(("_unknown", route));
        let span = tracing::info_span!(
            parent: None,
            "trellis.rpc.server",
            "otel.name" = %format_args!("trellis.rpc.server {api}:{method}"),
            "otel.kind" = "server",
            "rpc.system" = "trellis",
            "rpc.service" = api,
            "rpc.method" = method,
            "messaging.system" = "nats",
            "messaging.destination" = %format_args!("{api}:{method}"),
            "trellis.route" = %format_args!("{api}:{method}"),
            "trellis.request.id" = context.request_id.as_deref().filter(|id| id.len() <= 128),
            "trellis.outcome" = tracing::field::Empty,
        );
        let _ = span.set_parent(propagation::extract_context(&trace_pairs(context)));
        Self {
            observation: Some(observation),
            span,
        }
    }

    fn finish(&mut self, outcome: DispatchOutcome, handoff: Option<&ServerError>) {
        let final_outcome = handoff.map_or(outcome.as_str(), server_outcome);
        self.span.record("trellis.outcome", final_outcome);
        if handoff.is_some() {
            self.span
                .set_status(opentelemetry::trace::Status::error("reply handoff failed"));
        } else if matches!(outcome, DispatchOutcome::Failed(_)) {
            self.span
                .set_status(opentelemetry::trace::Status::error("request failed"));
        } else {
            self.span.set_status(opentelemetry::trace::Status::Ok);
        }
        if let Some(observation) = self.observation.take() {
            observation.finish(final_outcome);
        }
    }

    fn discard(mut self) {
        if let Some(observation) = self.observation.take() {
            observation.discard();
        }
    }
}

impl Drop for UnaryRequest {
    fn drop(&mut self) {
        if self.observation.is_some() {
            self.span.record("trellis.outcome", "cancelled");
            self.span
                .set_status(opentelemetry::trace::Status::error("request cancelled"));
        }
    }
}

/// Result of one decoded dispatch before reply handoff.
pub(crate) enum DispatchResponse {
    /// The request carried no reply inbox, so nothing is published.
    NoReply,
    /// One response is ready to publish.
    Reply(Box<DispatchedResponse>),
}

impl HandlerResponse {
    pub(crate) fn into_frames(self) -> Result<Vec<Bytes>, ServerError> {
        match self {
            Self::Frames(frames) => Ok(frames),
            Self::Error(payload) => Ok(vec![payload]),
            Self::LivePrepared(_) => Err(ServerError::Internal(
                "a live response requires a live owner and cannot be collected".to_owned(),
            )),
        }
    }

    pub(crate) fn into_first_frame(self, subject: &str) -> Result<Bytes, ServerError> {
        self.into_frames()?.into_iter().next().ok_or_else(|| {
            ServerError::Internal(format!("handler for '{subject}' returned no response"))
        })
    }

    /// Whether this response is a unary RPC for the server duration family.
    ///
    /// Stream, Live and live responses have their own lifetimes and must never
    /// be counted as unary RPC successes.
    pub(crate) fn is_unary(&self) -> bool {
        matches!(self, Self::Frames(_) | Self::Error(_))
    }
}

/// Whether one live route's dispatch error must be dropped without any reply.
///
/// The plan forbids reflecting a denial onto a reply that is not provably the
/// authenticated caller's inbox. Unverified, missing-proof, and foreign-reply
/// openings are therefore dropped silently; only setup errors for an already
/// authorized opening are answered by the ordinary error publisher.
fn is_dropped_live_denial(error: &ServerError) -> bool {
    matches!(
        error,
        ServerError::RequestDenied { .. }
            | ServerError::MissingProof { .. }
            | ServerError::MissingSessionKey { .. }
            | ServerError::MissingAuthorizationContext { .. }
            | ServerError::ReplyInboxMismatch { .. }
    )
}

/// Dispatch one decoded request to a request handler and encode a reply.
pub async fn dispatch_one<H>(
    handler: &H,
    request: InboundRequest,
) -> Result<Option<OutboundReply>, ServerError>
where
    H: RequestHandler,
{
    Ok(dispatch_all(handler, request)
        .await?
        .and_then(|mut replies| {
            if replies.is_empty() {
                None
            } else {
                Some(replies.remove(0))
            }
        }))
}

/// Dispatch one decoded request to a request handler and encode all replies.
pub async fn dispatch_all<H>(
    handler: &H,
    request: InboundRequest,
) -> Result<Option<Vec<OutboundReply>>, ServerError>
where
    H: RequestHandler,
{
    let registered_route = handler.route_token(&request.subject);
    let route = registered_route.unwrap_or_else(instruments::unknown_route);
    let live_route = handler.is_live_route(&request.subject);
    let mut unary = (handler.is_unary_rpc_route(&request.subject) && request.reply_to.is_some())
        .then(|| {
            UnaryRequest::start(
                &request.context,
                route,
                handler.rpc_identity(&request.subject),
            )
        });
    let reply_to = request.reply_to;
    let mut annotations =
        ErrorAnnotationContext::from_request(&request.subject, &request.context, handler);
    let opening = request.context.verified_opening.clone();
    let call = handler.handle_frames(&request.subject, request.payload, request.context);
    let (dispatch, result) = if let Some(unary) = &unary {
        dispatch_outcome(call.instrument(unary.span.clone())).await
    } else {
        dispatch_outcome(call).await
    };
    let result = match result {
        Ok(payloads) => Ok(reply_to.map(|reply_to| {
            payloads
                .into_iter()
                .map(|payload| encode_success_reply(reply_to.clone(), payload))
                .collect()
        })),
        Err(error) => match reply_to {
            Some(reply_to) if !live_route || !is_dropped_live_denial(&error) => {
                annotations
                    .after_dispatch(opening.current(), unary.as_ref().map(|unary| &unary.span));
                Ok(Some(vec![encode_error_reply_with_context(
                    reply_to,
                    &error,
                    &annotations,
                )]))
            }
            Some(_) => Ok(None),
            None => Err(error),
        },
    };

    if let Some(unary) = &mut unary {
        unary.finish(dispatch, None);
    }
    result
}

pub(crate) async fn dispatch_response<H>(
    handler: &H,
    request: InboundRequest,
) -> Result<DispatchResponse, ServerError>
where
    H: RequestHandler,
{
    let registered_route = handler.route_token(&request.subject);
    let route = registered_route.unwrap_or_else(instruments::unknown_route);
    let live_route = handler.is_live_route(&request.subject);
    let mut unary = handler.is_unary_rpc_route(&request.subject).then(|| {
        UnaryRequest::start(
            &request.context,
            route,
            handler.rpc_identity(&request.subject),
        )
    });
    let reply_to = request.reply_to;
    let mut annotations =
        ErrorAnnotationContext::from_request(&request.subject, &request.context, handler);
    let context = request.context.clone();
    let request_payload = request.payload.clone();
    let call = handler.handle_response(&request.subject, request.payload, request.context);
    let (dispatch, result) = if let Some(unary) = &unary {
        dispatch_outcome(call.instrument(unary.span.clone())).await
    } else {
        dispatch_outcome(call).await
    };

    let Some(reply_to) = reply_to else {
        // The saved typed outcome is authoritative; no reclassification.
        if let Some(unary) = &mut unary {
            unary.finish(dispatch, None);
        }
        return match result {
            Ok(_) => Ok(DispatchResponse::NoReply),
            Err(error) => Err(error),
        };
    };

    if context.verified_request().is_none() {
        if let Err(error) = &result {
            tracing::debug!(subject = %context.subject, %error, "service request dropped before verification");
        }
        if let Some(unary) = &mut unary {
            unary.finish(dispatch, None);
        }
        return Ok(DispatchResponse::NoReply);
    }

    // The typed outcome from dispatch is authoritative even when the error was
    // translated into a wire envelope; only a reply-publication failure may
    // amend it later.
    let (response, outcome) = match result {
        Ok(response) => (response, dispatch),
        Err(error) => {
            if live_route && is_dropped_live_denial(&error) {
                // A live opening whose reply is not provably the caller's inbox
                // must not receive a reflected denial on an unverified subject.
                if let Some(unary) = &mut unary {
                    unary.finish(dispatch, None);
                }
                return Ok(DispatchResponse::NoReply);
            }
            annotations.after_dispatch(
                context.verified_request(),
                unary.as_ref().map(|unary| &unary.span),
            );
            (
                HandlerResponse::Error(
                    encode_error_reply_with_context(reply_to.clone(), &error, &annotations).payload,
                ),
                dispatch,
            )
        }
    };
    // A live response owns its own lifetime; the unary server
    // observation and span must not count it, and only a registered route is a
    // unary surface. A unary observation and span stay open for the caller to
    // finish after the reply handoff.
    if !response.is_unary() {
        if let Some(unary) = unary.take() {
            unary.discard();
        }
    }
    Ok(DispatchResponse::Reply(Box::new(DispatchedResponse {
        context,
        request_payload,
        reply_to,
        response,
        annotations,
        unary,
        outcome,
    })))
}

/// Sign exact application reply bytes with current certified provider material.
pub async fn sign_verified_reply(
    client: &crate::client::TrellisClient,
    context: &RequestContext,
    action: &trellis_protocol::CatalogActionIdentity,
    reply: &OutboundReply,
) -> Result<HeaderMap, ServerError> {
    use base64::Engine as _;
    let verified = context
        .verified_request()
        .ok_or_else(|| ServerError::RequestDenied {
            subject: context.subject.clone(),
            session_key: String::new(),
        })?;
    let opening = verified.request();
    if verified.authorized_action() != Some(action)
        || opening.reply_subject.as_deref() != Some(&reply.reply_to)
        || opening.action != action.name
    {
        return Err(ServerError::Internal(
            "reply does not match verified opening".into(),
        ));
    }
    let owner = client.authorization_owner();
    let nats = context
        .transport
        .lease()
        .map(|lease| lease.nats().clone())
        .unwrap_or_else(|| client.nats());
    let deadline = client.transport_deadline();
    loop {
        let _published = client
            .acquire_transport(&[], &[], deadline)
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        let provider = owner
            .own_authority()
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        let result = async {
            let certificate = owner
                .authorize_provider(&nats, &provider, &opening.api_id, action)
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?;
            let binding = provider
                .authority()
                .provider_bindings
                .iter()
                .find(|binding| {
                    binding.api_id == opening.api_id && binding.generation == opening.api_generation
                })
                .ok_or_else(|| {
                    ServerError::Internal("provider generation does not match opening".into())
                })?;
            if certificate.generation != opening.api_generation {
                return Err(ServerError::Internal(
                    "provider certificate generation mismatch".into(),
                ));
            }
            let response = trellis_protocol::SessionResponse {
                trellis_instance_id: provider.authority().trellis_instance_id.clone(),
                transport_audience: provider.authority().transport_audience.clone(),
                provider_authority_digest: provider.digest().to_owned(),
                provider_certificate_digest: binding.provider_certificate_digest.clone(),
                api_id: opening.api_id.clone(),
                api_generation: opening.api_generation,
                action: opening.action.clone(),
                request_authority_digest: opening.authority_digest.clone(),
                request_id: opening.request_id.clone(),
                request_proof_digest: base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(verified.digest()),
                subject: reply.reply_to.clone(),
                kind: if reply.is_error {
                    trellis_protocol::SessionResponseKind::Error
                } else {
                    trellis_protocol::SessionResponseKind::Success
                },
                issued_at: owner.policy().now_unix_seconds,
            };
            let proof = client
                .auth()
                .create_response_proof(&response, &reply.payload)
                .map_err(|error| ServerError::Internal(error.to_string()))?;
            owner
                .assert_current(&provider)
                .map_err(|error| ServerError::Internal(error.to_string()))?;
            // Admission authorized this finite work; only the provider must still be
            // current when signing against the retained opening transcript.
            owner
                .assert_issuer_current(&certificate.issuer_key_id)
                .map_err(|error| ServerError::Internal(error.to_string()))?;
            let mut headers = HeaderMap::new();
            headers.insert(
                "Trellis-Session-Response",
                serde_json::to_string(&response)?,
            );
            headers.insert("proof", proof.as_str());
            if reply.is_error {
                headers.insert("status", "error");
            }
            Ok(headers)
        }
        .await;
        // Cold certificate reads may overlap ordinary own-authority promotion.
        // Reacquire only the local signing snapshot; never redispatch the handler
        // or retransmit its request, and retain the original signing deadline.
        if result.is_err()
            && owner
                .own_authority()
                .map_or(true, |current| current.digest() != provider.digest())
        {
            continue;
        }
        return result;
    }
}

async fn publish_response<H: RequestHandler>(
    client: &async_nats::Client,
    handler: &H,
    dispatched: DispatchedResponse,
) -> Result<(), ServerError> {
    let DispatchedResponse {
        context,
        request_payload,
        reply_to,
        response,
        annotations: _,
        mut unary,
        outcome,
    } = dispatched;
    let result = publish_handler_response(
        client,
        handler,
        &context,
        &request_payload,
        reply_to,
        response,
    )
    .await;
    // The unary observation and its span end with the actual reply handoff. A
    // delivered business failure sets an error status with a static bounded
    // description; a failed publication is an unavailable request.
    if let Some(unary) = &mut unary {
        unary.finish(outcome, result.as_ref().err());
    }
    result
}

async fn publish_handler_response<H: RequestHandler>(
    client: &async_nats::Client,
    handler: &H,
    context: &RequestContext,
    request_payload: &[u8],
    reply_to: String,
    response: HandlerResponse,
) -> Result<(), ServerError> {
    match response {
        HandlerResponse::Frames(frames) => {
            for payload in frames {
                let reply = encode_success_reply(reply_to.clone(), payload);
                let headers = handler
                    .reply_headers(context, request_payload, &reply)
                    .await?;
                client
                    .publish_with_headers(reply.reply_to, headers, reply.payload)
                    .await
                    .map_err(|error| ServerError::Internal(error.to_string()))?;
            }
        }
        HandlerResponse::Error(payload) => {
            let reply = OutboundReply {
                reply_to,
                payload,
                is_error: true,
            };
            let headers = handler
                .reply_headers(context, request_payload, &reply)
                .await?;
            client
                .publish_with_headers(reply.reply_to, headers, reply.payload)
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?;
        }
        HandlerResponse::LivePrepared(prepared) => {
            // One signed offer, no infinite reply loop. Ownership of the
            // reservation already moved to the connection's live manager.
            let _ = prepared.manager;
            let _ = prepared.request_id;
            client
                .publish_with_headers(reply_to, prepared.headers, prepared.offer)
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?;
        }
    }
    Ok(())
}

fn panic_to_server_error(panic: Box<dyn Any + Send>) -> ServerError {
    ServerError::Internal(format!(
        "request handler panicked: {}",
        panic_message(&*panic)
    ))
}

/// The message a panic was raised with, when it has one.
pub(crate) fn panic_message(panic: &(dyn Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|value| (*value).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no panic message".to_string())
}

/// Await one application handler future. A panic inside it is returned as
/// `Err` with the panic's message, so the loop that called the handler goes
/// on and treats the panic as that handler's failure.
pub(crate) async fn catch_handler_panic<F: std::future::Future>(
    future: F,
) -> Result<F::Output, String> {
    AssertUnwindSafe(future)
        .catch_unwind()
        .await
        .map_err(|panic| panic_message(&*panic))
}

/// Run an inbound NATS request loop until every subscription ends or `retire`
/// resolves.
///
/// Retirement uses the upstream subscription drain: it stops the broker from
/// delivering new messages on every subscription, then keeps polling so every
/// already-delivered message is accepted and handled. Independently-accepted
/// handler futures are never cancelled by a sibling failure; the first failure is
/// reported only after all of them have run to completion.
pub(crate) async fn run_nats_request_loop_until<H, R>(
    client: async_nats::Client,
    subscribers: Vec<async_nats::Subscriber>,
    handler: H,
    pin: super::router::GenerationPin,
    retire: R,
) -> Result<(), ServerError>
where
    H: RequestHandler,
    R: std::future::Future<Output = ()>,
{
    let mut stream = futures_util::stream::select_all(subscribers);
    tokio::pin!(retire);
    let mut retired = false;
    let mut first_error: Option<ServerError> = None;

    let mut in_flight = FuturesUnordered::new();
    loop {
        tokio::select! {
            message = stream.next() => {
                let Some(message) = message else {
                    tracing::info!(
                        retired,
                        in_flight = in_flight.len(),
                        connection_state = ?client.connection_state(),
                        "service request subscriptions exhausted"
                    );
                    break;
                };
                let mut request = decode_nats_request(&message);
                request.context.transport = pin.clone();
                let client = &client;
                let handler = &handler;
                in_flight.push(async move {
                    let subject = request.subject.clone();
                    match dispatch_response(handler, request).await {
                        Ok(DispatchResponse::Reply(dispatched)) => {
                            let reply_to = dispatched.reply_to.clone();
                            let request_id = dispatched.annotations.request_id.clone();
                            tracing::debug!(
                                %subject,
                                %reply_to,
                                request_id = ?request_id,
                                "publishing service request reply"
                            );
                            if let Err(error) =
                                publish_response(client, handler, *dispatched).await
                            {
                                tracing::warn!(
                                    %subject,
                                    %reply_to,
                                    request_id = ?request_id,
                                    %error,
                                    "service request reply publish failed"
                                );
                                return Err(error);
                            }
                        }
                        Ok(DispatchResponse::NoReply) => {}
                        Err(error) => {
                            tracing::debug!(%subject, %error, "service request rejected before handler dispatch");
                        }
                    }
                    Ok::<(), ServerError>(())
                            });
            }
            result = in_flight.next(), if !in_flight.is_empty() => {
                // One callback failing must not cancel its accepted siblings.
                if let Some(Err(error)) = result {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
            () = &mut retire, if !retired => {
                tracing::info!(
                    in_flight = in_flight.len(),
                    connection_state = ?client.connection_state(),
                    "service request retirement requested"
                );
                retired = true;
                // Stop new broker deliveries on every subscription via the
                // upstream drain, then keep polling so every message the broker
                // already delivered is accepted and handled before the loop ends.
                let taken = std::mem::take(&mut stream);
                let mut subscribers: Vec<async_nats::Subscriber> = taken.into_iter().collect();
                for subscriber in subscribers.iter_mut() {
                    let _ = subscriber.drain().await;
                }
                stream = futures_util::stream::select_all(subscribers);
            }
        }
    }

    while let Some(result) = in_flight.next().await {
        if let Err(error) = result {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }

    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::service::{
        BootstrapBinding, DeclaredRpcError, SchemaValidationIssue, ServiceHost, ValidationIssue,
    };

    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    struct DeclaredErrorHandler;

    impl RequestHandler for DeclaredErrorHandler {
        fn route_token(&self, subject: &str) -> Option<&'static str> {
            route_token_for(subject)
        }

        fn handle<'a>(
            &'a self,
            _subject: &'a str,
            _payload: Bytes,
            _context: RequestContext,
        ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
            Box::pin(async {
                Err(ServerError::DeclaredRpc(DeclaredRpcError::new(
                    "NotFoundError",
                    "Widget not found",
                    [
                        ("code", json!("missing-widget")),
                        (
                            "context",
                            json!({
                                "domain": "inventory",
                                "subject": "rpc.v1.Inventory.Get"
                            }),
                        ),
                    ],
                )))
            })
        }
    }

    struct PanicHandler;

    impl RequestHandler for PanicHandler {
        fn route_token(&self, subject: &str) -> Option<&'static str> {
            route_token_for(subject)
        }

        fn handle<'a>(
            &'a self,
            _subject: &'a str,
            _payload: Bytes,
            _context: RequestContext,
        ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
            Box::pin(async { panic!("boom") })
        }
    }

    #[tokio::test]
    async fn declared_error_reply_preserves_type_and_merges_runtime_context() {
        let host = test_service_host(DeclaredErrorHandler);
        let replies = dispatch_all(&host, test_request("rpc.v1.Inventory.Get"))
            .await
            .expect("dispatch should not fail")
            .expect("reply should be encoded");
        let payload = reply_payload(&replies[0]);

        assert_eq!(payload["type"], "NotFoundError");
        assert_eq!(payload["message"], "Widget not found");
        assert_eq!(payload["code"], "missing-widget");
        assert_eq!(payload["traceId"], TRACE_ID);
        assert!(payload.get("subject").is_none());

        let context = payload["context"]
            .as_object()
            .expect("context should stay an object");
        assert_eq!(context["domain"], "inventory");
        assert_eq!(context["requestId"], "request-123");
        assert_eq!(context["service"], "inventory-service");
        assert_eq!(context["contractId"], "inventory.service@v1");
        assert_eq!(context["contractDigest"], "sha256:inventory");
        assert_eq!(context["method"], "Inventory.Get");
        assert!(context.get("subject").is_none());
    }

    #[test]
    fn unexpected_error_reply_gives_the_caller_an_id_and_not_the_failure() {
        let error = ServerError::Internal("orders database at 10.0.0.5 refused".to_owned());
        let reply = encode_error_reply("_INBOX.reply".to_owned(), &error);
        let payload = reply_payload(&reply);

        assert_eq!(payload["type"], "UnexpectedError");
        assert_eq!(payload["message"], "An unexpected error has occurred");
        assert!(payload["id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(!payload.to_string().contains("10.0.0.5"));
    }

    #[tokio::test]
    async fn panic_error_reply_uses_same_runtime_context() {
        let host = test_service_host(PanicHandler);
        let replies = dispatch_all(&host, test_request("rpc.v1.Inventory.Get"))
            .await
            .expect("dispatch should catch panic")
            .expect("reply should be encoded");
        let payload = reply_payload(&replies[0]);

        assert_eq!(payload["type"], "UnexpectedError");
        assert_eq!(payload["traceId"], TRACE_ID);
        assert!(payload.get("subject").is_none());

        let context = payload["context"]
            .as_object()
            .expect("context should be an object");
        assert_eq!(context["requestId"], "request-123");
        assert_eq!(context["service"], "inventory-service");
        assert_eq!(context["contractId"], "inventory.service@v1");
        assert_eq!(context["contractDigest"], "sha256:inventory");
        assert_eq!(context["method"], "Inventory.Get");
        assert!(!payload.to_string().contains("boom"));
        assert!(context.get("subject").is_none());
    }

    #[tokio::test]
    async fn schema_validation_error_reply_uses_correct_type() {
        struct SchemaValidationHandler;

        impl RequestHandler for SchemaValidationHandler {
            fn handle<'a>(
                &'a self,
                _subject: &'a str,
                _payload: Bytes,
                _context: RequestContext,
            ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
                Box::pin(async {
                    Err(ServerError::SchemaValidation {
                        issues: Box::new(vec![SchemaValidationIssue {
                            path: "/items".to_string(),
                            schema_path: Some("#/properties/items".to_string()),
                            keyword: "minItems".to_string(),
                            code: "test.items.required".to_string(),
                            message: "Add at least one item.".to_string(),
                            label: Some("Items".to_string()),
                            note: None,
                            i18n_key: None,
                            severity: None,
                            params: Some(
                                vec![("limit".to_string(), serde_json::json!(1))]
                                    .into_iter()
                                    .collect(),
                            ),
                        }]),
                    })
                })
            }
        }

        let host = test_service_host(SchemaValidationHandler);
        let replies = dispatch_all(&host, test_request("rpc.v1.Test.Validate"))
            .await
            .expect("dispatch should not fail")
            .expect("reply should be encoded");
        let payload = reply_payload(&replies[0]);

        assert_eq!(payload["type"], "SchemaValidationError");
        assert_eq!(payload["message"], "Schema validation failed.");

        let issues = payload["issues"]
            .as_array()
            .expect("issues should be an array");
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0]["code"], "test.items.required");
        assert_eq!(issues[0]["keyword"], "minItems");
        assert_eq!(issues[0]["path"], "/items");

        assert_eq!(payload["traceId"], TRACE_ID);
        let context = payload["context"]
            .as_object()
            .expect("context should exist");
        assert_eq!(context["requestId"], "request-123");
        assert_eq!(context["service"], "inventory-service");
    }

    #[tokio::test]
    async fn validation_error_reply_uses_correct_type() {
        struct ValidationHandler;

        impl RequestHandler for ValidationHandler {
            fn handle<'a>(
                &'a self,
                _subject: &'a str,
                _payload: Bytes,
                _context: RequestContext,
            ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
                Box::pin(async {
                    Err(ServerError::Validation {
                        issues: Box::new(vec![ValidationIssue {
                            path: "/name".to_string(),
                            message: "minLength: minimum length is 3".to_string(),
                        }]),
                    })
                })
            }
        }

        let host = test_service_host(ValidationHandler);
        let replies = dispatch_all(&host, test_request("rpc.v1.Test.Validate"))
            .await
            .expect("dispatch should not fail")
            .expect("reply should be encoded");
        let payload = reply_payload(&replies[0]);

        assert_eq!(payload["type"], "ValidationError");
        assert_eq!(payload["message"], "Data validation failed.");

        let issues = payload["issues"]
            .as_array()
            .expect("issues should be an array");
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0]["path"], "/name");

        assert_eq!(payload["traceId"], TRACE_ID);
        let context = payload["context"]
            .as_object()
            .expect("context should exist");
        assert_eq!(context["requestId"], "request-123");
        assert_eq!(context["service"], "inventory-service");
    }

    #[test]
    fn invalid_traceparent_does_not_add_trace_id() {
        let annotations = ErrorAnnotationContext::from_request(
            "rpc.v1.Inventory.Get",
            &RequestContext {
                traceparent: Some(
                    "00-00000000000000000000000000000000-00f067aa0ba902b7-01".to_string(),
                ),
                ..test_context("rpc.v1.Inventory.Get")
            },
            &DeclaredErrorHandler,
        );

        assert_eq!(annotations.trace_id(), None);
    }

    fn test_request(subject: &str) -> InboundRequest {
        InboundRequest {
            subject: subject.to_string(),
            payload: Bytes::new(),
            reply_to: Some("reply.inbox".to_string()),
            context: test_context(subject),
        }
    }

    fn test_context(subject: &str) -> RequestContext {
        RequestContext {
            resuming: false,
            operation_progress: None,
            subject: subject.to_string(),
            session_key: None,
            proof: None,
            authorization_context: None,
            iat: None,
            request_id: Some("request-123".to_string()),
            required_capabilities: None,
            required_permission: None,
            reply_to: Some("reply.inbox".to_string()),
            caller: None,
            traceparent: Some(TRACEPARENT.to_string()),
            tracestate: None,
            transport: Default::default(),
            ..Default::default()
        }
    }

    /// Real native provisioning, SDK publication, and consumer verification share
    /// the exact event bytes and descriptor; altered or fenced events are denied.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn session_event_publication_binds_payload_descriptor_and_currentness() {
        use crate::auth::{discover_native_oauth, NativeCredentialScope, NativeOAuthClient};
        use crate::client::{
            PreparedTrellisEvent, ServiceConnectWithContractOptions, TrellisClient,
            UserConnectOptions,
        };
        use crate::service::local_validator::LocalAuthVerifier;
        use std::time::Duration;
        use trellis_runtime_apis::apis::trellis_health_v1::events::StatusChanged;
        use trellis_runtime_apis::participants::trellis_health_runtime::Participant;

        let mut runtime = trellis_testkit::TrellisTestRuntime::builder()
            .start()
            .await
            .unwrap();
        let identity = runtime
            .register_service_sharing_apis::<Participant>("event-proof-health")
            .await
            .unwrap();
        let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
            .await
            .unwrap();
        let publisher =
            TrellisClient::connect_service_with_contract(ServiceConnectWithContractOptions {
                nats_servers: server.nats_servers.clone(),
                trust: server.trust.clone(),
                participant_id: identity.participant_id(),
                provisioned_identity_seed_base64url: identity.seed(),
                name: Some(identity.name()),
                timeout_ms: 10_000,
            })
            .await
            .unwrap();

        let native = NativeOAuthClient::open(
            runtime.workdir().join("credentials/event-subscriber"),
            NativeCredentialScope {
                issuer: server.issuer,
                instance_id: server.trust.instance_id.clone(),
                account: server.trust.account.clone(),
                client_id: "trellis.cli".into(),
                credential_handle: ulid::Ulid::generate(),
            },
            server.trust,
        )
        .await
        .unwrap();
        let login = native
            .start_device(&serde_json::json!([
                {
                    "type":"trellis_capabilities",
                    "required":StatusChanged::SUBSCRIBE_CAPABILITIES,
                    "optional": []
                }
            ]))
            .await
            .unwrap();
        runtime
            .approve_device_login("trellis.cli", login.user_code())
            .await
            .unwrap();
        let mut login = login.complete().await.unwrap();
        login.refresh(login.trust.clone()).await.unwrap();
        let subscriber = TrellisClient::connect_user(UserConnectOptions::new(
            server.nats_servers,
            10_000,
            login,
        ))
        .await
        .unwrap();
        let mut messages = subscriber
            .nats()
            .subscribe(StatusChanged::SUBJECT)
            .await
            .unwrap();
        subscriber.nats().flush().await.unwrap();

        // Preserve non-normalized JSON exactly as a durable outbox does.
        let payload = Bytes::from_static(b"{ \"status\" : \"offline\", \"extra\": true }");
        let event = PreparedTrellisEvent::new(
            StatusChanged::SUBJECT,
            payload.clone(),
            trellis_protocol::encode_event_descriptor_identity(
                StatusChanged::API_ID,
                StatusChanged::DESCRIPTOR_NAME
                    .strip_prefix("event.")
                    .unwrap(),
                StatusChanged::SUBSCRIBE_SUBJECT
                    .split('.')
                    .filter(|token| *token == "*")
                    .count(),
            )
            .unwrap(),
        );
        publisher.publish_prepared(&event).await.unwrap();
        let message = tokio::time::timeout(Duration::from_secs(10), messages.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.payload, payload);
        let publication: trellis_protocol::SessionEvent = serde_json::from_str(
            message
                .headers
                .as_ref()
                .unwrap()
                .get("Trellis-Session-Event")
                .unwrap()
                .as_str(),
        )
        .unwrap();
        assert_eq!(publication.api_id, StatusChanged::API_ID);
        assert_eq!(publication.action, "StatusChanged");
        assert_eq!(publication.event_id, event.event_id());
        let action = trellis_protocol::CatalogActionIdentity {
            kind: trellis_protocol::ApiSurfaceKind::Event,
            name: "StatusChanged".into(),
            direction: trellis_protocol::PermissionAction::Publish,
        };
        let verifier = LocalAuthVerifier::new(
            subscriber.authorization_owner().clone(),
            subscriber.nats(),
            StatusChanged::API_ID,
        );
        verifier
            .verify_event(
                message.subject.as_str(),
                &message.payload,
                message.headers.as_ref(),
                StatusChanged::API_ID,
                &action,
                None,
            )
            .await
            .unwrap();
        assert!(verifier
            .verify_event(
                message.subject.as_str(),
                b"{}",
                message.headers.as_ref(),
                StatusChanged::API_ID,
                &action,
                None
            )
            .await
            .is_err());
        let mut altered = message.headers.clone().unwrap();
        let mut substituted = publication;
        substituted.api_id = "trellis.jobs@v1".into();
        altered.insert(
            "Trellis-Session-Event",
            serde_json::to_string(&substituted).unwrap(),
        );
        assert!(verifier
            .verify_event(
                message.subject.as_str(),
                &message.payload,
                Some(&altered),
                StatusChanged::API_ID,
                &action,
                None
            )
            .await
            .is_err());

        // Terminal closure is a real lifecycle transition, not a coverage setter.
        publisher.shutdown_native_runtime().await.unwrap();
        assert!(publisher.publish_prepared(&event).await.is_err());
        drop(messages);
        subscriber.shutdown_native_runtime().await.unwrap();
        assert!(verifier
            .verify_event(
                message.subject.as_str(),
                &message.payload,
                message.headers.as_ref(),
                StatusChanged::API_ID,
                &action,
                None
            )
            .await
            .is_err());
        runtime.shutdown().await.unwrap();
    }

    fn reply_payload(reply: &OutboundReply) -> Value {
        serde_json::from_slice(&reply.payload).expect("reply should contain json")
    }

    fn test_service_host<H>(handler: H) -> ServiceHost<H> {
        ServiceHost::new(
            "inventory-service",
            BootstrapBinding {
                contract_id: "inventory.service@v1".to_string(),
                digest: "sha256:inventory".to_string(),
            },
            handler,
        )
    }

    /// Distinct route tokens keep concurrent provider tests independent.
    const SUCCESS_ROUTE: &str = "test@v1:Route.Success";
    const DECLARED_ROUTE: &str = "test@v1:Route.Declared";
    const DENIED_ROUTE: &str = "test@v1:Route.Denied";
    const LIVE_ROUTE: &str = "test@v1:Route.Live";
    const PLAIN_ROUTE: &str = "test@v1:Route.Plain";
    const PANIC_ROUTE: &str = "test@v1:Route.Panic";
    const ENVELOPE_ROUTE: &str = "test@v1:Route.Envelope";

    fn route_token_for(subject: &str) -> Option<&'static str> {
        match subject {
            "test.success" => Some(SUCCESS_ROUTE),
            "test.declared" => Some(DECLARED_ROUTE),
            "test.denied" => Some(DENIED_ROUTE),
            "test.live" => Some(LIVE_ROUTE),
            "test.plain" => Some(PLAIN_ROUTE),
            "test.panic" => Some(PANIC_ROUTE),
            "test.envelope" => Some(ENVELOPE_ROUTE),
            _ => None,
        }
    }

    struct DeniedHandler;

    impl RequestHandler for DeniedHandler {
        fn route_token(&self, subject: &str) -> Option<&'static str> {
            route_token_for(subject)
        }

        fn is_live_route(&self, subject: &str) -> bool {
            subject == "test.live"
        }

        fn handle<'a>(
            &'a self,
            subject: &'a str,
            _payload: Bytes,
            _context: RequestContext,
        ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
            Box::pin(async move {
                Err(ServerError::RequestDenied {
                    subject: subject.to_string(),
                    session_key: "session-key".to_string(),
                })
            })
        }
    }

    struct SuccessHandler;

    impl RequestHandler for SuccessHandler {
        fn route_token(&self, subject: &str) -> Option<&'static str> {
            route_token_for(subject)
        }

        fn handle<'a>(
            &'a self,
            _subject: &'a str,
            _payload: Bytes,
            _context: RequestContext,
        ) -> BoxFuture<'a, Result<Bytes, ServerError>> {
            Box::pin(async { Ok(Bytes::from_static(b"{}")) })
        }
    }

    /// Reads `trellis.rpc.server` samples by outcome for one route token.
    ///
    /// Filtering by the exact registered token keeps concurrently running
    /// provider tests from observing each other's samples.
    fn server_outcomes_for(
        capture: &crate::telemetry::capture::MetricCapture,
        route: &str,
    ) -> Vec<(String, u64)> {
        capture
            .points_for("trellis.rpc.server.duration")
            .into_iter()
            .filter(|point| {
                point
                    .attributes
                    .iter()
                    .any(|(key, value)| key == "trellis.route" && value == route)
            })
            .filter_map(|point| {
                let outcome = point
                    .attributes
                    .iter()
                    .find(|(key, _)| key == "trellis.outcome")
                    .map(|(_, value)| value.clone())?;
                Some((outcome, point.count))
            })
            .collect()
    }

    /// Runs one real dispatch and returns its route's cumulative samples.
    async fn recorded_dispatch<H: RequestHandler>(
        handler: H,
        subject: &'static str,
        capture: &crate::telemetry::capture::MetricCapture,
    ) -> Vec<(String, u64)> {
        let host = test_service_host(handler);
        let _ = dispatch_all(&host, test_request(subject)).await;
        capture.flush();
        let route = route_token_for(subject).expect("test subjects carry a route token");
        let mut samples = server_outcomes_for(capture, route);
        samples.sort();
        samples
    }

    #[tokio::test]
    async fn dispatch_outcomes_classify_business_results_not_envelopes() {
        let _guard = crate::telemetry::capture::meter_test_lock().await;
        let capture = crate::telemetry::capture::process_capture();

        // Counts are cumulative across the process, so each phase compares the
        // increase it caused rather than an absolute total.
        capture.flush();
        let baseline = server_outcomes_for(&capture, SUCCESS_ROUTE)
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        let after_success = recorded_dispatch(SuccessHandler, "test.success", &capture).await;
        let added = added_since(&baseline, &after_success);
        assert_eq!(
            added,
            vec![("ok".to_string(), 1)],
            "one success must add exactly one ok sample"
        );
        let baseline = after_success
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();

        let after_declared =
            recorded_dispatch(DeclaredErrorHandler, "test.declared", &capture).await;
        assert_eq!(
            added_since(&baseline, &after_declared),
            vec![("declared_error".to_string(), 1)],
            "an error reply must add only the declared_error sample"
        );
        let baseline = after_declared
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();

        let after_denied = recorded_dispatch(DeniedHandler, "test.denied", &capture).await;
        assert_eq!(
            added_since(&baseline, &after_denied),
            vec![("denied".to_string(), 1)],
            "a denial must add exactly one denied sample"
        );
        let baseline = after_denied
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();

        let after_panic = recorded_dispatch(PanicHandler, "test.panic", &capture).await;
        assert_eq!(
            added_since(&baseline, &after_panic),
            vec![("error".to_string(), 1)],
            "a panic must add exactly one internal error sample"
        );
    }

    #[tokio::test]
    async fn dispatch_error_envelope_never_records_ok() {
        let _guard = crate::telemetry::capture::meter_test_lock().await;
        let capture = crate::telemetry::capture::process_capture();
        let baseline = std::collections::BTreeMap::new();

        let host = test_service_host(DeclaredErrorHandler);
        let replies = dispatch_all(&host, test_request("test.envelope"))
            .await
            .expect("dispatch should not fail")
            .expect("reply should be encoded");
        // The caller still receives the exact encoded error envelope.
        assert!(replies[0].is_error);
        capture.flush();

        let added = added_since(&baseline, &server_outcomes_for(&capture, ENVELOPE_ROUTE));
        assert_eq!(
            added,
            vec![("declared_error".to_string(), 1)],
            "an error envelope must add the error sample and never an ok sample"
        );
    }

    #[tokio::test]
    async fn denied_live_route_is_dropped_without_a_reflected_reply() {
        let host = test_service_host(DeniedHandler);
        // A registered live route is dropped regardless of the payload shape, so
        // a malformed/nested opening cannot slip past a body discriminator.
        let mut request = test_request("test.live");
        request.payload = Bytes::from_static(
                br#"{"format":"trellis.live.v1","type":"open","openId":"c29tZS1ub25jZS0xNg","receiveMaxPayloadBytes":1048576,"input":{}}"#,
            );
        let dropped = dispatch_all(&host, request)
            .await
            .expect("dispatch should not fail");
        assert!(
            dropped.is_none(),
            "a denied live route must be dropped without a reflected reply"
        );
        let dropped_malformed = dispatch_all(&host, test_request("test.live"))
            .await
            .expect("dispatch should not fail");
        assert!(
            dropped_malformed.is_none(),
            "a live route denial is dropped even for a non-opening payload"
        );

        // An ordinary denied non-live request keeps its encoded error reply.
        let replies = dispatch_all(&host, test_request("test.plain"))
            .await
            .expect("dispatch should not fail")
            .expect("an ordinary denial still replies");
        assert!(
            replies[0].is_error,
            "ordinary denials keep their error reply"
        );
    }

    #[tokio::test]
    async fn unfinished_unary_observation_records_one_cancellation() {
        let _guard = crate::telemetry::capture::meter_test_lock().await;
        let capture = crate::telemetry::capture::process_capture();
        capture.flush();
        let baseline = server_outcomes_for(&capture, SUCCESS_ROUTE)
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        let observation = UnaryRequest::start(&RequestContext::default(), SUCCESS_ROUTE, None);
        drop(observation);
        capture.flush();
        assert_eq!(
            added_since(&baseline, &server_outcomes_for(&capture, SUCCESS_ROUTE)),
            vec![("cancelled".to_owned(), 1)]
        );
    }

    /// Outcome counts added between two cumulative samples.
    fn added_since(
        baseline: &std::collections::BTreeMap<String, u64>,
        current: &[(String, u64)],
    ) -> Vec<(String, u64)> {
        let mut added: Vec<(String, u64)> = current
            .iter()
            .filter_map(|(outcome, count)| {
                let previous = baseline.get(outcome).copied().unwrap_or(0);
                (*count > previous).then_some((outcome.clone(), count - previous))
            })
            .collect();
        added.sort();
        added
    }
}
