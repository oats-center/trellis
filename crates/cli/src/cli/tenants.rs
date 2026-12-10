use clap::{Args, Subcommand};

use super::PageArgs;

#[derive(Debug, Subcommand)]
/// Manage workspace tenants and select the active default tenant.
pub enum TenantsCommand {
    /// List tenants on the installation.
    List(TenantsListArgs),
    /// Show details, counts, and live JetStream usage for one tenant.
    Get(TenantIdArgs),
    /// Create a new workspace tenant.
    Create(TenantsCreateArgs),
    /// Update a tenant's title, description, or NATS/JetStream quotas.
    Update(TenantsUpdateArgs),
    /// Re-enable a disabled workspace tenant.
    Enable(TenantStateArgs),
    /// Disable a workspace tenant, suspending its runtime cell and traffic.
    Disable(TenantStateArgs),
    /// Delete a workspace tenant (must have no active deployments).
    Delete(TenantStateArgs),
    /// Set or clear the default tenant saved for the active CLI profile.
    Use(TenantsUseArgs),
}

#[derive(Debug, Args)]
pub struct TenantsListArgs {
    #[command(flatten)]
    pub page: PageArgs,
    /// Filter tenants by ID, title, or description.
    #[arg(long)]
    pub search: Option<String>,
}

#[derive(Debug, Args)]
pub struct TenantIdArgs {
    /// Tenant identifier (for example `krishi-dev`).
    pub tenant_id: String,
}

#[derive(Debug, Args)]
pub struct TenantsCreateArgs {
    /// Lowercase alphanumeric/hyphen tenant identifier (e.g. `krishi-dev`).
    pub tenant_id: String,
    /// Human-readable display title.
    #[arg(long)]
    pub title: String,
    /// Optional description of this workspace tenant.
    #[arg(long, default_value = "")]
    pub description: String,
    /// Optional JetStream max storage limit in bytes.
    #[arg(long)]
    pub max_storage_bytes: Option<u64>,
    /// Optional JetStream max memory limit in bytes.
    #[arg(long)]
    pub max_memory_bytes: Option<u64>,
    /// Optional max concurrent NATS connections for this tenant.
    #[arg(long)]
    pub max_connections: Option<u64>,
    /// Optional max JetStream streams for this tenant.
    #[arg(long)]
    pub max_streams: Option<u64>,
    /// Optional max JetStream consumers for this tenant.
    #[arg(long)]
    pub max_consumers: Option<u64>,
}

#[derive(Debug, Args)]
pub struct TenantsUpdateArgs {
    /// Tenant identifier to update.
    pub tenant_id: String,
    /// Updated display title (keeps current title when omitted).
    #[arg(long)]
    pub title: Option<String>,
    /// Updated description (keeps current description when omitted).
    #[arg(long)]
    pub description: Option<String>,
    /// Optional JetStream max storage limit in bytes.
    #[arg(long)]
    pub max_storage_bytes: Option<u64>,
    /// Optional JetStream max memory limit in bytes.
    #[arg(long)]
    pub max_memory_bytes: Option<u64>,
    /// Optional max concurrent NATS connections.
    #[arg(long)]
    pub max_connections: Option<u64>,
    /// Optional max JetStream streams.
    #[arg(long)]
    pub max_streams: Option<u64>,
    /// Optional max JetStream consumers.
    #[arg(long)]
    pub max_consumers: Option<u64>,
    /// Clear all custom quotas back to unlimited.
    #[arg(long)]
    pub clear_quotas: bool,
    /// Expected revision for optimistic concurrency (fetched automatically if omitted).
    #[arg(long)]
    pub revision: Option<u64>,
}

#[derive(Debug, Args)]
pub struct TenantStateArgs {
    /// Tenant identifier.
    pub tenant_id: String,
    /// Expected revision for optimistic concurrency (fetched automatically if omitted).
    #[arg(long)]
    pub revision: Option<u64>,
}

#[derive(Debug, Args)]
pub struct TenantsUseArgs {
    /// Tenant identifier to target for scoped administrative commands (omit or
    /// pass `--clear` / `default` to reset). Non-admin multi-tenant users switch
    /// workspaces by signing in again at the installation's root URL.
    pub tenant_id: Option<String>,
    /// Clear the saved default tenant for this profile.
    #[arg(long)]
    pub clear: bool,
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;

    use crate::cli::{Cli, TenantsCommand, TopLevelCommand};

    #[test]
    fn rejects_global_tenant_flag_and_parses_tenants_subcommands() {
        assert!(
            Cli::try_parse_from(["trellis", "--tenant", "krishi-dev", "roles", "list"]).is_err(),
            "ordinary commands must not accept a global --tenant flag"
        );
        assert!(
            Cli::try_parse_from(["trellis", "--tenant", "krishi-dev", "whoami"]).is_err(),
            "whoami must not accept --tenant"
        );

        let list_all =
            Cli::try_parse_from(["trellis", "tenants", "list", "--all"]).expect("parse list --all");
        match list_all.command {
            TopLevelCommand::Tenants(TenantsCommand::List(args)) => {
                assert!(args.page.all);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let create = Cli::try_parse_from([
            "trellis",
            "tenants",
            "create",
            "krishi-dev",
            "--title",
            "Krishi Dev",
            "--max-storage-bytes",
            "1048576",
        ])
        .expect("parse tenants create");
        match create.command {
            TopLevelCommand::Tenants(TenantsCommand::Create(args)) => {
                assert_eq!(args.tenant_id, "krishi-dev");
                assert_eq!(args.title, "Krishi Dev");
                assert_eq!(args.max_storage_bytes, Some(1_048_576));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let update = Cli::try_parse_from([
            "trellis",
            "tenants",
            "update",
            "krishi-dev",
            "--clear-quotas",
            "--max-streams",
            "50",
        ])
        .expect("parse tenants update");
        match update.command {
            TopLevelCommand::Tenants(TenantsCommand::Update(args)) => {
                assert_eq!(args.tenant_id, "krishi-dev");
                assert!(args.clear_quotas);
                assert_eq!(args.max_streams, Some(50));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let use_cmd =
            Cli::try_parse_from(["trellis", "tenants", "use", "krishi-dev"]).expect("parse use");
        match use_cmd.command {
            TopLevelCommand::Tenants(TenantsCommand::Use(args)) => {
                assert_eq!(args.tenant_id.as_deref(), Some("krishi-dev"));
                assert!(!args.clear);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
