use std::{future::Future, pin::Pin};

use trellis_rs::jobs::keys::JobKeyState;

/// One retained Auth-managed Jobs queue binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobResourceBinding {
    /// Qualified service participant identity.
    pub service: String,
    /// Service-local Job queue name.
    pub job_type: String,
    /// Physical work stream.
    pub stream: String,
    /// Physical durable work consumer.
    pub consumer: String,
}

/// Authoritative keyed coordinator state and the Jobs stream horizon captured after it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobKeySnapshot {
    /// Current distributed coordinator state.
    pub state: JobKeyState,
    /// Lifecycle stream sequence observed after reading that state.
    pub jobs_horizon: u64,
}

/// One active Auth-managed scheduled job queue binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduledJobBinding {
    /// Owning deployment ULID.
    pub deployment_id: String,
    /// Resource binding ID digest.
    pub resource_id: String,
    /// Qualified service participant identity.
    pub service: String,
    /// Service-local Job queue name.
    pub job_type: String,
    /// Publish prefix for `JOBS` lifecycle events.
    pub publish_prefix: String,
    /// Maximum delivery attempts configured on the queue.
    pub max_deliver: i64,
    /// Optional creation-relative deadline in milliseconds.
    pub default_deadline_ms: Option<i64>,
    /// Authored 5-field cron expression (mutually exclusive with `every_ms`).
    pub cron: Option<String>,
    /// Authored IANA timezone for cron evaluation.
    pub timezone: Option<String>,
    /// Authored fixed interval in milliseconds (mutually exclusive with `cron`).
    pub every_ms: Option<u64>,
    /// Overlap policy (`"skip"` or `"queue"`).
    pub overlap: String,
    /// Misfire policy (`"skip"` or `"coalesce"`).
    pub misfire: String,
    /// Static JSON payload literal (`{}` when absent).
    pub payload: serde_json::Value,
}

/// Auth resource evidence and coordinator lookup used by Jobs advisory and query paths.
pub trait JobResourceResolver: Send + Sync {
    /// Resolve one exact physical Jobs consumer, including retained bindings.
    fn by_consumer<'a>(
        &'a self,
        stream: &'a str,
        consumer: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<JobResourceBinding>, String>> + Send + 'a>>;

    /// Resolve the queue whose lifecycle subjects start with `publish_prefix`.
    ///
    /// NATS authorization confines each deployment to its own prefix, so this
    /// is the authoritative owner of every event published under it.
    fn by_publish_prefix<'a>(
        &'a self,
        publish_prefix: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<JobResourceBinding>, String>> + Send + 'a>>;

    /// Read one current managed keyed coordinator entry and capture its Jobs stream horizon.
    fn key_snapshot<'a>(
        &'a self,
        service: &'a str,
        job_type: &'a str,
        key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<JobKeySnapshot>, String>> + Send + 'a>>;

    /// List all currently active scheduled job queue bindings.
    fn list_scheduled_bindings<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<ScheduledJobBinding>, String>> + Send + 'a>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}
