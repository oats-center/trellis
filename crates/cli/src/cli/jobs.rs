use clap::{Args, Subcommand};

use super::PageArgs;

#[derive(Debug, Subcommand)]
/// Inspect and administer Jobs and dead-lettered jobs.
pub enum JobsCommand {
    /// List jobs matching optional filters.
    List(JobsListArgs),
    /// Inspect one job's full detail, timeline, and attempts.
    Inspect(JobIdArgs),
    /// Retry a failed job.
    Retry(JobActionArgs),
    /// Cancel a queued or active job.
    Cancel(JobActionArgs),
    /// List, replay, or dismiss dead-lettered jobs.
    #[command(subcommand)]
    Dlq(JobsDlqCommand),
}

#[derive(Debug, Args)]
pub struct JobsListArgs {
    /// Filter by service name.
    #[arg(long)]
    pub service: Option<String>,
    /// Filter by job type.
    #[arg(long, name = "type")]
    pub job_type: Option<String>,
    /// Filter by job state (repeatable: pending, active, retry, completed,
    /// failed, cancelled, dead).
    #[arg(long)]
    pub state: Vec<String>,
    /// Text search query.
    #[arg(long)]
    pub search: Option<String>,
    #[command(flatten)]
    pub page: PageArgs,
}

#[derive(Debug, Args)]
pub struct JobIdArgs {
    /// Job ID to inspect.
    #[arg(allow_hyphen_values = true)]
    pub id: String,
}

#[derive(Debug, Args)]
pub struct JobActionArgs {
    /// Job ID to act on.
    #[arg(allow_hyphen_values = true)]
    pub id: String,
    /// Optional operator reason recorded in the job timeline.
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Subcommand)]
/// Manage dead-lettered jobs.
pub enum JobsDlqCommand {
    /// List dead-lettered jobs.
    List(JobsDlqListArgs),
    /// Replay a dead-lettered job back onto its queue.
    Replay(JobActionArgs),
    /// Dismiss a dead-lettered job.
    Dismiss(JobActionArgs),
}

#[derive(Debug, Args)]
pub struct JobsDlqListArgs {
    /// Filter by service name.
    #[arg(long)]
    pub service: Option<String>,
    /// Filter by job type.
    #[arg(long, name = "type")]
    pub job_type: Option<String>,
    /// Return entries since this RFC3339 timestamp.
    #[arg(long)]
    pub since: Option<String>,
    #[command(flatten)]
    pub page: PageArgs,
}
