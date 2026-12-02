use clap::{Args, Subcommand};

use super::PageArgs;

#[derive(Debug, Subcommand)]
/// Query recorded security and administration audit entries.
pub enum AuditCommand {
    /// List security audit entries, newest first.
    List(AuditListArgs),
}

#[derive(Debug, Args)]
pub struct AuditListArgs {
    /// Filter by actor principal ID.
    #[arg(long)]
    pub actor: Option<String>,
    /// Filter by exact audit event kind.
    #[arg(long)]
    pub kind: Option<String>,
    /// Filter by exact target ID.
    #[arg(long)]
    pub target: Option<String>,
    /// Return entries created at or after this RFC3339 timestamp.
    #[arg(long)]
    pub since: Option<String>,
    /// Return entries created at or before this RFC3339 timestamp.
    #[arg(long)]
    pub until: Option<String>,
    /// Case-insensitive substring search across kind, target, actor, and data.
    #[arg(long)]
    pub search: Option<String>,
    #[command(flatten)]
    pub page: PageArgs,
}
