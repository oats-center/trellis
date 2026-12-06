use futures_util::TryStreamExt as _;
use miette::IntoDiagnostic;
use trellis_rs::generated::{Timestamp, Ulid};
use trellis_runtime_apis::{
    __types::trellis::{AuthAuditQueryRequest, AuthName, AuthPath, AuthSearch},
    CursorQuery,
};

use crate::{app::connect_authenticated_cli_client, cli::*, output};

fn page(args: &PageArgs) -> Option<CursorQuery> {
    (args.cursor.is_some() || args.limit.is_some()).then(|| CursorQuery {
        cursor: args.cursor.clone(),
        limit: args.limit,
    })
}

const AUDIT_COLUMNS: &[output::Column<'_>] = &[
    output::time_col("Time", "createdAt"),
    output::col("Kind", "kind"),
    output::col("Actor", "actorPrincipalId"),
    output::col("Target", "targetId"),
    output::muted("ID", "auditId"),
];

pub(super) async fn run(format: OutputFormat, command: AuditCommand) -> miette::Result<()> {
    let (_state, connected) = connect_authenticated_cli_client().await?;
    let client = trellis_runtime_apis::apps::trellis_cli::Client::from_generated(connected)
        .trellis_auth_v1();
    match command {
        AuditCommand::List(args) => {
            let input = AuthAuditQueryRequest {
                tenant_id: crate::app::native_auth::active_tenant_id(),
                page: page(&args.page),
                actor_principal_id: args
                    .actor
                    .as_deref()
                    .map(Ulid::parse)
                    .transpose()
                    .into_diagnostic()?,
                kind: args.kind.map(AuthName),
                target_id: args.target.map(AuthPath),
                since: args
                    .since
                    .as_deref()
                    .map(Timestamp::parse)
                    .transpose()
                    .into_diagnostic()?,
                until: args
                    .until
                    .as_deref()
                    .map(Timestamp::parse)
                    .transpose()
                    .into_diagnostic()?,
                search: args.search.map(AuthSearch),
                extra: Default::default(),
            };
            if args.page.all {
                let items = client.audit_query_items(input);
                if output::is_json(format) {
                    return output::print_json_stream(items).await;
                }
                let collected = items
                    .map_err(|error| miette::miette!("{error}"))
                    .try_collect::<Vec<_>>()
                    .await?;
                output::table(&collected, AUDIT_COLUMNS, "No security audit entries.")
            } else {
                let response = client
                    .audit_query(&input)
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |page| {
                    output::table(
                        output::list(page, "items"),
                        AUDIT_COLUMNS,
                        "No security audit entries.",
                    )?;
                    output::more_pages(page);
                    Ok(())
                })
            }
        }
    }
}
