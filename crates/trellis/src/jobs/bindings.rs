//! Binding helpers for the jobs runtime.

use std::collections::BTreeMap;

use crate::service::ServiceResourceBindings;
use serde::Deserialize;
use serde_json::Value;

/// Resolved service-local jobs binding derived from Trellis resource bindings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(JobsBinding), "`.")]
pub struct JobsBinding {
    /// Logical registered service name projected in job admin views.
    #[doc = concat!("The `", stringify!(service_name), "` value.")]
    pub service_name: String,
    /// Service namespace used in job subjects.
    #[doc = concat!("The `", stringify!(namespace), "` value.")]
    pub namespace: String,
    /// Queue bindings keyed by logical queue type.
    #[doc = concat!("The `", stringify!(queues), "` value.")]
    pub queues: BTreeMap<String, JobsQueueBinding>,
}

/// Full worker runtime binding including the work stream name.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(JobsRuntimeBinding), "`.")]
pub struct JobsRuntimeBinding {
    /// Service-local queue binding data.
    #[doc = concat!("The `", stringify!(jobs), "` value.")]
    pub jobs: JobsBinding,
    /// Bound work stream name used for consumer creation.
    #[doc = concat!("The `", stringify!(work_stream), "` value.")]
    pub work_stream: String,
}

/// Resolved runtime settings for one jobs queue type.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc = concat!("Public Trellis data type `", stringify!(JobsQueueBinding), "`.")]
pub struct JobsQueueBinding {
    /// Logical queue type from the contract binding.
    #[doc = concat!("The `", stringify!(queue_type), "` value.")]
    pub queue_type: String,
    /// Publish prefix for lifecycle events in the jobs stream.
    #[doc = concat!("The `", stringify!(publish_prefix), "` value.")]
    pub publish_prefix: String,
    /// Publish prefix for live-only updates, when declared.
    #[doc = concat!("The `", stringify!(updates_prefix), "` value.")]
    pub updates_prefix: Option<String>,
    /// Work subject consumed by the worker.
    #[doc = concat!("The `", stringify!(work_subject), "` value.")]
    pub work_subject: String,
    /// Durable consumer name for the queue.
    #[doc = concat!("The `", stringify!(consumer_name), "` value.")]
    pub consumer_name: String,
    /// Maximum ordinary handler attempts; broker redelivery remains unlimited.
    #[doc = concat!("The `", stringify!(max_deliver), "` value.")]
    pub max_deliver: u64,
    /// Redelivery backoff schedule in milliseconds.
    #[doc = concat!("The `", stringify!(backoff_ms), "` value.")]
    pub backoff_ms: Vec<u64>,
    /// Ack wait in milliseconds for the durable consumer.
    #[doc = concat!("The `", stringify!(ack_wait_ms), "` value.")]
    pub ack_wait_ms: u64,
    /// Optional business deadline applied to newly created jobs.
    #[doc = concat!("The `", stringify!(default_deadline_ms), "` value.")]
    pub default_deadline_ms: Option<u64>,
    /// Declared update schema name, when live updates are enabled.
    #[doc = concat!("The `", stringify!(update), "` value.")]
    pub update: Option<String>,
    /// Optional normalized keyed concurrency policy.
    #[doc = concat!("The `", stringify!(key_concurrency), "` value.")]
    pub key_concurrency: Option<JobKeyConcurrencyBinding>,
    /// Optional normalized queue-depth policy for keyed queues.
    #[doc = concat!("The `", stringify!(queue), "` value.")]
    pub queue: Option<JobQueueDepthBinding>,
}

/// Normalized keyed concurrency policy for one jobs queue.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(JobKeyConcurrencyBinding), "`.")]
pub struct JobKeyConcurrencyBinding {
    /// Ordered key template segments.
    #[doc = concat!("The `", stringify!(key), "` value.")]
    pub key: Vec<String>,
    /// Maximum active jobs for one derived key.
    #[doc = concat!("The `", stringify!(max_active), "` value.")]
    pub max_active: u32,
    /// Key lease heartbeat interval in milliseconds.
    #[doc = concat!("The `", stringify!(heartbeat_interval_ms), "` value.")]
    pub heartbeat_interval_ms: u64,
    /// Key lease TTL in milliseconds.
    #[doc = concat!("The `", stringify!(heartbeat_ttl_ms), "` value.")]
    pub heartbeat_ttl_ms: u64,
    /// Behavior for expired active slots.
    #[doc = concat!("The `", stringify!(stale_policy), "` value.")]
    pub stale_policy: JobKeyStalePolicy,
}

/// Stale active-key policy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
#[doc = concat!("Public Trellis value set `", stringify!(JobKeyStalePolicy), "`.")]
pub enum JobKeyStalePolicy {
    /// Fence expired attempts while preserving displaced-job cleanup obligations.
    FailStale,
    /// Block later jobs while an active key slot is stale.
    Block,
}

/// Normalized queue-depth policy for one keyed jobs queue.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(JobQueueDepthBinding), "`.")]
pub struct JobQueueDepthBinding {
    /// Maximum queued jobs allowed for one derived key.
    #[doc = concat!("The `", stringify!(max_queued_per_key), "` value.")]
    pub max_queued_per_key: u64,
    /// Behavior when the per-key queue is full.
    #[doc = concat!("The `", stringify!(when_full), "` value.")]
    pub when_full: JobQueueWhenFull,
}

/// Queue-full policy for keyed jobs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
#[doc = concat!("Public Trellis value set `", stringify!(JobQueueWhenFull), "`.")]
pub enum JobQueueWhenFull {
    /// Reject the new job.
    Reject,
    /// Return the existing active or queued job.
    Coalesce,
    /// Replace the oldest queued job for the same key.
    ReplaceOldest,
}

/// Errors returned while decoding jobs bindings from core bootstrap data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[doc = concat!("Public Trellis value set `", stringify!(JobsBindingError), "`.")]
pub enum JobsBindingError {
    #[error("bindings response is missing resources.jobs")]
    MissingJobsResource,
    #[error("bindings response is missing resources.jobs.workStream")]
    MissingWorkStream,
    #[error("invalid jobs queue binding for queue type '{queue_type}': {details}")]
    InvalidQueueBinding { queue_type: String, details: String },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobsQueueBindingValue {
    publish_prefix: String,
    updates_prefix: Option<String>,
    work_subject: String,
    consumer_name: String,
    max_deliver: u64,
    backoff_ms: Vec<u64>,
    ack_wait_ms: u64,
    default_deadline_ms: Option<u64>,
    update: Option<JobUpdateBindingValue>,
    key_concurrency: Option<JobKeyConcurrencyBinding>,
    queue: Option<JobQueueDepthBinding>,
}

#[derive(Debug, Deserialize)]
struct JobUpdateBindingValue {
    schema: String,
}

/// Parse a raw jobs binding map into the handwritten runtime binding type.
#[doc = concat!("Trellis API operation `", stringify!(parse_jobs_binding), "`.")]
pub fn parse_jobs_binding(
    service_name: &str,
    namespace: &str,
    queues: &BTreeMap<String, Value>,
) -> Result<JobsBinding, JobsBindingError> {
    let mut bindings = BTreeMap::new();
    for (queue_type, value) in queues {
        let parsed = JobsQueueBindingValue::deserialize(value).map_err(|error| {
            JobsBindingError::InvalidQueueBinding {
                queue_type: queue_type.to_string(),
                details: error.to_string(),
            }
        })?;
        if parsed.update.is_some() != parsed.updates_prefix.is_some() {
            return Err(JobsBindingError::InvalidQueueBinding {
                queue_type: queue_type.to_string(),
                details: "update and updatesPrefix must be present together".to_string(),
            });
        }
        bindings.insert(
            queue_type.clone(),
            JobsQueueBinding {
                queue_type: queue_type.to_string(),
                publish_prefix: parsed.publish_prefix,
                updates_prefix: parsed.updates_prefix,
                work_subject: parsed.work_subject,
                consumer_name: parsed.consumer_name,
                max_deliver: parsed.max_deliver,
                backoff_ms: parsed.backoff_ms,
                ack_wait_ms: parsed.ack_wait_ms,
                default_deadline_ms: parsed.default_deadline_ms,
                update: parsed.update.map(|update| update.schema),
                key_concurrency: parsed.key_concurrency,
                queue: parsed.queue,
            },
        );
    }
    Ok(JobsBinding {
        service_name: service_name.to_owned(),
        namespace: namespace.to_owned(),
        queues: bindings,
    })
}

impl TryFrom<&ServiceResourceBindings> for JobsRuntimeBinding {
    type Error = JobsBindingError;

    fn try_from(binding: &ServiceResourceBindings) -> Result<Self, Self::Error> {
        let jobs = binding
            .jobs
            .as_ref()
            .ok_or(JobsBindingError::MissingJobsResource)?;
        let mut queues = BTreeMap::new();
        for (queue_type, queue) in &jobs.queues {
            queues.insert(
                queue.queue_type.clone(),
                JobsQueueBinding {
                    queue_type: queue.queue_type.clone(),
                    publish_prefix: queue.publish_prefix.clone(),
                    updates_prefix: queue.updates_prefix.clone(),
                    work_subject: queue.work_subject.clone(),
                    consumer_name: queue.consumer_name.clone(),
                    max_deliver: i64_to_u64(queue.max_deliver, queue_type, "maxDeliver")?,
                    backoff_ms: queue
                        .backoff_ms
                        .iter()
                        .copied()
                        .map(|value| i64_to_u64(value, queue_type, "backoffMs"))
                        .collect::<Result<Vec<_>, _>>()?,
                    ack_wait_ms: i64_to_u64(queue.ack_wait_ms, queue_type, "ackWaitMs")?,
                    default_deadline_ms: queue
                        .default_deadline_ms
                        .map(|value| i64_to_u64(value, queue_type, "defaultDeadlineMs"))
                        .transpose()?,
                    update: queue.update.as_ref().map(|update| update.schema.clone()),
                    key_concurrency: queue.key_concurrency.clone(),
                    queue: queue.queue.clone(),
                },
            );
        }

        let work_stream = jobs
            .work_stream
            .clone()
            .ok_or(JobsBindingError::MissingWorkStream)?;

        Ok(Self {
            jobs: JobsBinding {
                service_name: jobs.service_name.clone(),
                namespace: jobs.namespace.clone(),
                queues,
            },
            work_stream,
        })
    }
}

fn i64_to_u64(value: i64, queue_type: &str, field: &str) -> Result<u64, JobsBindingError> {
    if value < 0 {
        return Err(JobsBindingError::InvalidQueueBinding {
            queue_type: queue_type.to_string(),
            details: format!("{field} must be a non-negative integer"),
        });
    }
    Ok(value as u64)
}
