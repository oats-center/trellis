use bytes::Bytes;
use futures_util::future::BoxFuture;
use std::sync::Arc;

use super::local_validator::AuthenticatedCaller;
use super::request_loop::HandlerResponse;
use super::{RequestContext, Router, ServerError};

/// Result returned by request validators after checking caller authorization.
#[derive(Debug, Clone, Default, PartialEq)]
#[doc = concat!("Public Trellis data type `", stringify!(RequestValidation), "`.")]
pub struct RequestValidation {
    #[doc = concat!("The `", stringify!(allowed), "` value.")]
    pub allowed: bool,
    #[doc = concat!("The `", stringify!(caller), "` value.")]
    pub caller: Option<AuthenticatedCaller>,
    /// Server-authorized reply inbox prefix for this session.
    pub inbox_prefix: Option<String>,
}

impl RequestValidation {
    /// Construct an allowed validation result with no caller metadata.
    #[doc = concat!("Trellis API operation `", stringify!(allowed), "`.")]
    pub fn allowed() -> Self {
        Self {
            allowed: true,
            caller: None,
            inbox_prefix: None,
        }
    }

    /// Construct an allowed validation result with caller metadata.
    #[doc = concat!("Trellis API operation `", stringify!(allowed_caller), "`.")]
    pub fn allowed_caller(caller: AuthenticatedCaller) -> Self {
        Self {
            allowed: true,
            caller: Some(caller),
            inbox_prefix: None,
        }
    }

    /// Construct a denied validation result.
    #[doc = concat!("Trellis API operation `", stringify!(denied), "`.")]
    pub fn denied() -> Self {
        Self {
            allowed: false,
            caller: None,
            inbox_prefix: None,
        }
    }
}

/// Auth validator called before dispatching requests to mounted handlers.
pub trait RequestValidator: Send + Sync {
    fn validate<'a>(
        &'a self,
        subject: &'a str,
        payload: &'a Bytes,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<RequestValidation, ServerError>>;

    /// Verify caller possession for a separately grant-authorized transport request.
    fn validate_possession<'a>(
        &'a self,
        subject: &'a str,
        payload: &'a Bytes,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<RequestValidation, ServerError>> {
        self.validate(subject, payload, context)
    }

    /// Recheck that an admitted streaming request remains authorized without
    /// replaying its one-shot request proof.
    fn revalidate_current<'a>(
        &'a self,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<bool, ServerError>>;
}

impl<V> RequestValidator for std::sync::Arc<V>
where
    V: RequestValidator + ?Sized,
{
    fn validate<'a>(
        &'a self,
        subject: &'a str,
        payload: &'a Bytes,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<RequestValidation, ServerError>> {
        (**self).validate(subject, payload, context)
    }

    fn validate_possession<'a>(
        &'a self,
        subject: &'a str,
        payload: &'a Bytes,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<RequestValidation, ServerError>> {
        (**self).validate_possession(subject, payload, context)
    }

    fn revalidate_current<'a>(
        &'a self,
        context: &'a RequestContext,
    ) -> BoxFuture<'a, Result<bool, ServerError>> {
        (**self).revalidate_current(context)
    }
}

/// A router wrapper that enforces auth validation before handler execution.
/// Optional callback that resolves an alternate tenant-scoped [`Router`] after
/// cryptographic authentication and capability verification succeed on the root
/// router. Returning `Ok(None)` dispatches to the root router.
pub type TenantRouterResolver = Arc<
    dyn Fn(&str, &[u8], &RequestContext) -> Result<Option<Arc<Router>>, ServerError> + Send + Sync,
>;

pub struct AuthenticatedRouter<V>
where
    V: RequestValidator,
{
    router: Router,
    validator: Arc<V>,
    tenant_resolver: Option<TenantRouterResolver>,
}

impl<V> AuthenticatedRouter<V>
where
    V: RequestValidator + 'static,
{
    /// Registered route token for one inbound request subject.
    pub(crate) fn route_token(&self, subject: &str) -> Option<&'static str> {
        self.router.route_token(subject)
    }

    /// Whether one subject is a registered unary request/reply RPC surface.
    pub(crate) fn is_unary_rpc_route(&self, subject: &str) -> bool {
        self.router.is_unary_rpc_route(subject)
    }

    /// Whether one subject is a registered live observation route.
    pub(crate) fn is_live_route(&self, subject: &str) -> bool {
        self.router.is_live_route(subject)
    }

    #[doc = concat!("Trellis API operation `", stringify!(new), "`.")]
    pub fn new(router: Router, validator: V) -> Self {
        Self {
            router,
            validator: Arc::new(validator),
            tenant_resolver: None,
        }
    }

    /// Attach a tenant router resolver invoked after authentication succeeds.
    pub fn with_tenant_resolver(mut self, resolver: TenantRouterResolver) -> Self {
        self.tenant_resolver = Some(resolver);
        self
    }

    #[doc = concat!("Trellis API operation `", stringify!(inner), "`.")]
    pub fn inner(&self) -> &Router {
        &self.router
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(handle_request), "`.")]
    pub async fn handle_request(
        &self,
        subject: &str,
        payload: Bytes,
        context: RequestContext,
    ) -> Result<Bytes, ServerError> {
        let session_key = String::new();

        if context
            .proof
            .as_deref()
            .map(|proof| proof.is_empty())
            .unwrap_or(true)
        {
            return Err(ServerError::MissingProof {
                subject: subject.to_string(),
            });
        }

        let context = self.context_with_required_capabilities(subject, &payload, context)?;
        let validation = if context.handler_authorizes {
            self.validator
                .validate_possession(subject, &payload, &context)
                .await?
        } else {
            self.validator.validate(subject, &payload, &context).await?
        };
        if !validation.allowed {
            return Err(ServerError::RequestDenied {
                subject: subject.to_string(),
                session_key,
            });
        }

        validate_reply_inbox(
            subject,
            &session_key,
            validation.inbox_prefix.as_deref(),
            context.reply_to.as_deref(),
        )?;

        let context = RequestContext {
            caller: validation.caller,
            ..context
        };
        let target = if let Some(ref resolver) = self.tenant_resolver {
            resolver(subject, &payload, &context)?
        } else {
            None
        };
        let router = target.as_deref().unwrap_or(&self.router);
        let result = router
            .handle_request(subject, payload, context.clone())
            .await;
        require_authorized_opening(subject, &context)?;
        result
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(handle_request_frames), "`.")]
    pub async fn handle_request_frames(
        &self,
        subject: &str,
        payload: Bytes,
        context: RequestContext,
    ) -> Result<Vec<Bytes>, ServerError> {
        let session_key = String::new();

        if context
            .proof
            .as_deref()
            .map(|proof| proof.is_empty())
            .unwrap_or(true)
        {
            return Err(ServerError::MissingProof {
                subject: subject.to_string(),
            });
        }

        let context = self.context_with_required_capabilities(subject, &payload, context)?;
        let validation = if context.handler_authorizes {
            self.validator
                .validate_possession(subject, &payload, &context)
                .await?
        } else {
            self.validator.validate(subject, &payload, &context).await?
        };
        if !validation.allowed {
            return Err(ServerError::RequestDenied {
                subject: subject.to_string(),
                session_key,
            });
        }

        validate_reply_inbox(
            subject,
            &session_key,
            validation.inbox_prefix.as_deref(),
            context.reply_to.as_deref(),
        )?;

        let context = RequestContext {
            caller: validation.caller,
            ..context
        };
        let target = if let Some(ref resolver) = self.tenant_resolver {
            resolver(subject, &payload, &context)?
        } else {
            None
        };
        let router = target.as_deref().unwrap_or(&self.router);
        let result = router
            .handle_request_frames(subject, payload, context.clone())
            .await;
        require_authorized_opening(subject, &context)?;
        result
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(handle_request_response), "`.")]
    pub async fn handle_request_response(
        &self,
        subject: &str,
        payload: Bytes,
        context: RequestContext,
    ) -> Result<HandlerResponse, ServerError> {
        let session_key = String::new();

        if context
            .proof
            .as_deref()
            .map(|proof| proof.is_empty())
            .unwrap_or(true)
        {
            return Err(ServerError::MissingProof {
                subject: subject.to_string(),
            });
        }

        let context = self.context_with_required_capabilities(subject, &payload, context)?;
        let validation = if context.handler_authorizes {
            self.validator
                .validate_possession(subject, &payload, &context)
                .await?
        } else {
            self.validator.validate(subject, &payload, &context).await?
        };
        if !validation.allowed {
            return Err(ServerError::RequestDenied {
                subject: subject.to_string(),
                session_key,
            });
        }

        validate_reply_inbox(
            subject,
            &session_key,
            validation.inbox_prefix.as_deref(),
            context.reply_to.as_deref(),
        )?;

        let context = RequestContext {
            caller: validation.caller,
            ..context
        };
        let target = if let Some(ref resolver) = self.tenant_resolver {
            resolver(subject, &payload, &context)?
        } else {
            None
        };
        let router = target.as_deref().unwrap_or(&self.router);
        let result = router
            .handle_request_response(subject, payload, context.clone())
            .await;
        require_authorized_opening(subject, &context)?;
        result
    }

    fn context_with_required_capabilities(
        &self,
        subject: &str,
        payload: &[u8],
        context: RequestContext,
    ) -> Result<RequestContext, ServerError> {
        Ok(RequestContext {
            required_capabilities: self.router.required_capabilities(subject, payload)?,
            required_permission: self.router.required_permission(subject, payload)?,
            handler_authorizes: self.router.handler_authorizes(subject),
            ..context
        })
    }
}

fn require_authorized_opening(subject: &str, context: &RequestContext) -> Result<(), ServerError> {
    if context
        .verified_request()
        .is_some_and(|verified| verified.authorized_action().is_some())
    {
        return Ok(());
    }
    Err(ServerError::RequestDenied {
        subject: subject.to_owned(),
        session_key: String::new(),
    })
}

fn validate_reply_inbox(
    subject: &str,
    session_key: &str,
    authorized_prefix: Option<&str>,
    reply_to: Option<&str>,
) -> Result<(), ServerError> {
    let Some(reply_to) = reply_to else {
        return Ok(());
    };
    let fallback = format!("_INBOX.{}", &session_key[..16.min(session_key.len())]);
    let prefix = authorized_prefix.unwrap_or(&fallback);
    if reply_to == prefix || reply_to.starts_with(&format!("{prefix}.")) {
        return Ok(());
    }

    tracing::warn!(reply_to, prefix, "request reply inbox prefix mismatch");
    Err(ServerError::ReplyInboxMismatch {
        subject: subject.to_string(),
        session_key: session_key.to_string(),
        reply_to: reply_to.to_string(),
        expected_prefix: prefix.to_string(),
    })
}
