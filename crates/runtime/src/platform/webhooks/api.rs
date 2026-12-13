//! `trellis.webhooks@v1`: endpoints and request records. Trellis checks the
//! caller's `attempts.*` capability before a handler runs.

use serde_json::json;
use trellis_idl::WebhookVerifier;
use trellis_protocol::model::IdKind;
use trellis_rs::service::{DeclaredRpcError, ServerError};
use trellis_runtime_apis::apis::trellis_webhooks_v1::Provider;

use super::{Endpoint, Webhooks};

fn declared(error_type: &'static str, message: &str) -> ServerError {
    ServerError::DeclaredRpc(DeclaredRpcError::new(
        error_type,
        message,
        std::iter::empty::<(&'static str, serde_json::Value)>(),
    ))
}

fn not_found(what: &str) -> ServerError {
    declared("trellis.webhooks@v1::NotFoundError", what)
}

fn unavailable(what: &str) -> ServerError {
    declared("trellis.webhooks@v1::Unavailable", what)
}

fn invalid(what: &str) -> ServerError {
    declared("trellis.webhooks@v1::ValidationError", what)
}

/// The request loop logs the cause under the error ID the caller receives.
fn unexpected(error: impl std::fmt::Display) -> ServerError {
    ServerError::DeclaredRpc(
        DeclaredRpcError::new(
            "trellis.webhooks@v1::UnexpectedError",
            "Request failed",
            std::iter::empty::<(&'static str, serde_json::Value)>(),
        )
        .with_cause(error),
    )
}

fn wire<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, ServerError> {
    serde_json::from_value(value).map_err(unexpected)
}

impl Webhooks {
    /// The URL senders use for one URL ID of an endpoint.
    fn url(&self, endpoint: &Endpoint, id: &str) -> String {
        format!(
            "{}/webhooks/{}/{id}",
            self.inner.origin, endpoint.record.service_name
        )
    }

    fn describe(
        &self,
        endpoint: &Endpoint,
        summary: super::records::EndpointSummary,
    ) -> serde_json::Value {
        let record = &endpoint.record;
        let definition = &record.definition;
        let super::records::EndpointSummary { matches, recent } = summary;
        // When a request that arrived under this field's current generation
        // last matched `key`; matches of other fields and earlier generations
        // never stand in.
        let last_matched = |field: &str, key: super::verify::KeyMatch| {
            let generation = endpoint.record.values.get(field)?.generation?;
            matches
                .get(&(field.to_owned(), generation, key.as_str().to_owned()))
                .copied()
                .map(super::rfc3339)
        };
        // Each secret is listed once, however many checks read it.
        let mut secrets = Vec::new();
        let mut listed = std::collections::BTreeSet::new();
        for verifier in &definition.verifiers {
            let fields: Vec<&String> = match verifier {
                WebhookVerifier::Hmac(hmac) => vec![&hmac.key],
                WebhookVerifier::Token { secret, .. } => vec![secret],
                WebhookVerifier::Basic { password, .. } => vec![password],
                _ => Vec::new(),
            };
            for field in fields.into_iter().filter(|field| listed.insert(*field)) {
                secrets.push(serde_json::json!({
                    "name": field,
                    "isSet": endpoint.text(field).is_some(),
                    "previousAcceptedUntil": endpoint.previous_accepted_until(field).map(super::rfc3339),
                    "currentLastMatchedAt": last_matched(field, super::verify::KeyMatch::Current),
                    "previousLastMatchedAt": last_matched(field, super::verify::KeyMatch::Previous),
                }));
            }
        }
        let settings = &endpoint.settings;
        let previous_urls: Vec<_> = record
            .previous_urls
            .iter()
            .map(|id| self.url(endpoint, id))
            .collect();
        let mode = match definition.mode {
            trellis_idl::WebhookMode::Async => "async",
            trellis_idl::WebhookMode::Sync => "sync",
        };
        let verifiers: Vec<_> = definition
            .verifiers
            .iter()
            .map(trellis_idl::webhook::describe_verifier)
            .collect();
        let recent: Vec<_> = recent
            .into_iter()
            .map(|(outcome, count)| json!({"outcome": outcome, "count": count.to_string()}))
            .collect();
        serde_json::json!({
            "service": record.deployment_id,
            "endpoint": record.endpoint,
            "title": record.title,
            "description": record.description,
            "url": self.url(endpoint, &record.current_url),
            "previousUrls": previous_urls,
            "enabled": record.endpoint_enabled && record.deployment_enabled,
            "mode": mode,
            "methods": definition.methods,
            "verifiers": verifiers,
            "decides": definition.decide.is_some(),
            "unauthenticated": definition.verifiers.contains(&WebhookVerifier::None),
            "secrets": secrets,
            "settings": {
                "requestsPerSecond": settings.requests_per_second,
                "burst": settings.burst,
                "failuresPerMinute": settings.failures_per_minute,
                "maxBodyBytes": settings.max_body.min(self.inner.ceiling).to_string(),
                "dedupeWindowMs": settings.dedupe_window_ms.to_string(),
                "syncDecideDeadlineMs": settings.sync_decide_deadline_ms.to_string(),
                "asyncDecideDeadlineMs": settings.async_decide_deadline_ms.to_string(),
                "rotationOverlapMs": settings.rotation_overlap_ms.to_string(),
                "recordRetentionMs": settings.record_retention_ms.to_string(),
                "intakeRetentionMs": settings.intake_retention_ms.to_string(),
                "intakeMaxBytes": settings.intake_max_bytes.to_string(),
            },
            "recent": recent,
        })
    }

    /// Verify a stored request of `service`'s `endpoint` again with the
    /// current verifiers and secrets, against its original bytes and receive
    /// time, under the same rules as the worker.
    async fn reverify(
        &self,
        service: &str,
        endpoint: &str,
        attempt_id: &str,
    ) -> Result<serde_json::Value, ServerError> {
        let records = &self.inner.records;
        let attempt = records
            .get(attempt_id)
            .await
            .map_err(unexpected)?
            .filter(|attempt| attempt.service == service && attempt.endpoint == endpoint)
            .ok_or_else(|| not_found("no such request"))?;
        let sequence = attempt.stream_sequence.ok_or_else(|| {
            unavailable("this request was not stored, so it cannot be verified again")
        })?;
        let request = self
            .stored(&attempt.service, sequence)
            .await
            .map_err(unexpected)?
            .ok_or_else(|| unavailable("the request has left the intake stream"))?;
        let endpoint = self
            .directory()
            .by_name
            .get(&(attempt.service.clone(), attempt.endpoint.clone()))
            .cloned()
            .ok_or_else(|| unavailable("the endpoint is not served"))?;
        let verdict = self
            .verify(&endpoint, &request, trellis_idl::WebhookMode::Async, 1)
            .await;
        let outcome = verdict.outcome(true);
        self.count(&endpoint.record.endpoint, outcome.outcome);
        records
            .set_outcome(attempt_id, &attempt.outcome, outcome)
            .await
            .map_err(unexpected)?;
        let attempt = records
            .get(attempt_id)
            .await
            .map_err(unexpected)?
            .ok_or_else(|| not_found("no such request"))?;
        serde_json::to_value(attempt).map_err(unexpected)
    }
}

fn resolve_webhooks_target(
    context: &trellis_rs::service::ServiceHandlerContext,
    root: &Webhooks,
    oauth: &crate::platform::auth::OAuthEngine,
    requested_tenant: Option<&str>,
    extra: &serde_json::Map<String, serde_json::Value>,
    capability: &str,
) -> Result<Webhooks, ServerError> {
    let tid = requested_tenant
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            extra
                .get("tenantId")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("default");
    crate::platform::auth::administration::verify_caller_tenant_scope(
        context.request(),
        tid,
        capability,
    )?;
    if tid == "default" || tid == "system" {
        return Ok(root.clone());
    }
    let Some(cell) = oauth.tenant_cells().and_then(|cells| cells.get(tid)) else {
        return Err(not_found(&format!("tenant '{tid}' is not active")));
    };
    Ok(cell.webhooks.clone())
}

/// Register the `trellis.webhooks@v1` handlers on the platform's provider.
pub(crate) fn register<P>(
    provider: &mut Provider<'_, P>,
    webhooks: Webhooks,
    oauth: std::sync::Arc<crate::platform::auth::OAuthEngine>,
) where
    P: trellis_rs::generated::ParticipantDescriptor,
{
    let shared = webhooks.clone();
    let list_oauth = std::sync::Arc::clone(&oauth);
    provider.register_endpoints_list(move |context, input| {
        let webhooks = shared.clone();
        let oauth = std::sync::Arc::clone(&list_oauth);
        async move {
            let webhooks = resolve_webhooks_target(
                &context,
                &webhooks,
                &oauth,
                input.tenant_id.as_deref(),
                &input.extra,
                "trellis.webhooks.v1:attempts.query",
            )?;
            let directory = webhooks.directory();
            let mut summaries = webhooks
                .inner
                .records
                .summaries(input.service.as_deref(), super::now_ms() - 86_400_000)
                .await
                .map_err(unexpected)?;
            let mut endpoints = Vec::new();
            for endpoint in directory.by_name.values() {
                if input
                    .service
                    .as_ref()
                    .is_some_and(|service| *service != endpoint.record.deployment_id)
                {
                    continue;
                }
                endpoints.push(webhooks.describe(
                    endpoint,
                    summaries.remove(&endpoint.key()).unwrap_or_default(),
                ));
            }
            wire(serde_json::json!({ "endpoints": endpoints }))
        }
    });
    let shared = webhooks.clone();
    let query_oauth = std::sync::Arc::clone(&oauth);
    provider.register_attempts_query(move |context, input| {
        let webhooks = shared.clone();
        let oauth = std::sync::Arc::clone(&query_oauth);
        async move {
            let webhooks = resolve_webhooks_target(
                &context,
                &webhooks,
                &oauth,
                input.tenant_id.as_deref(),
                &input.extra,
                "trellis.webhooks.v1:attempts.query",
            )?;
            let limit = input.limit.unwrap_or(50).clamp(1, 500);
            let since = match &input.since {
                Some(since) => Some(
                    time::OffsetDateTime::parse(
                        &since.to_string(),
                        &time::format_description::well_known::Rfc3339,
                    )
                    .map_err(|_| invalid("since must be a timestamp"))?
                    .unix_timestamp()
                        * 1000,
                ),
                None => None,
            };
            if input
                .before
                .as_ref()
                .is_some_and(|before| !before.is_one_of(&[IdKind::WebhookAttempt]))
            {
                return Err(invalid("`before` is not a webhook attempt ID"));
            }
            let attempts = webhooks
                .inner
                .records
                .query(
                    &input.service,
                    input.endpoint.clone(),
                    input
                        .outcome
                        .as_ref()
                        .map(|outcome| outcome.as_str().to_owned()),
                    since,
                    input.before.as_ref().map(ToString::to_string),
                    limit + 1,
                )
                .await
                .map_err(unexpected)?;
            let more = attempts.len() > limit as usize;
            let attempts: Vec<_> = attempts.into_iter().take(limit as usize).collect();
            let next = more
                .then(|| attempts.last().map(|attempt| attempt.attempt_id.clone()))
                .flatten();
            wire(serde_json::json!({ "attempts": attempts, "next": next }))
        }
    });
    let shared = webhooks.clone();
    let inspect_oauth = std::sync::Arc::clone(&oauth);
    provider.register_attempts_inspect(move |context, input| {
        let webhooks = shared.clone();
        let oauth = std::sync::Arc::clone(&inspect_oauth);
        async move {
            let webhooks = resolve_webhooks_target(
                &context,
                &webhooks,
                &oauth,
                None,
                &input.extra,
                "trellis.webhooks.v1:attempts.inspect",
            )?;
            if !input.attempt_id.is_one_of(&[IdKind::WebhookAttempt]) {
                return Err(invalid("not a webhook attempt ID"));
            }
            let attempt = webhooks
                .inner
                .records
                .get(&input.attempt_id.to_string())
                .await
                .map_err(unexpected)?
                .filter(|attempt| {
                    attempt.service == input.service && attempt.endpoint == input.endpoint
                })
                .ok_or_else(|| not_found("no such request"))?;
            let delivery = match attempt.stream_sequence {
                Some(sequence) => webhooks
                    .stored(&attempt.service, sequence)
                    .await
                    .ok()
                    .flatten()
                    .map(|request| {
                        request.delivery(&request.fresh_delivery_id(), &request.checks, None)
                    }),
                None => None,
            };
            wire(serde_json::json!({ "attempt": attempt, "delivery": delivery }))
        }
    });
    let shared = webhooks;
    provider.register_attempts_reverify(move |context, input| {
        let webhooks = shared.clone();
        let oauth = std::sync::Arc::clone(&oauth);
        async move {
            let webhooks = resolve_webhooks_target(
                &context,
                &webhooks,
                &oauth,
                None,
                &input.extra,
                "trellis.webhooks.v1:attempts.reverify",
            )?;
            if !input.attempt_id.is_one_of(&[IdKind::WebhookAttempt]) {
                return Err(invalid("not a webhook attempt ID"));
            }
            let attempt = webhooks
                .reverify(
                    &input.service,
                    &input.endpoint,
                    &input.attempt_id.to_string(),
                )
                .await?;
            wire(serde_json::json!({ "attempt": attempt }))
        }
    });
    provider.register_decide(|_context, _input| async move {
        Err(invalid(
            "Decide describes what a service's decide handler receives; Trellis never serves it",
        ))
    });
}
