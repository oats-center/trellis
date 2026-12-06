use trellis_protocol::model::IdKind;
use trellis_rs::generated::{Uint64, Ulid};
use trellis_runtime_apis::{
    __types::trellis::{
        AuthDescription, AuthIdempotencyKey, AuthName, AuthSearch, AuthTenantCreateRequest,
        AuthTenantDeleteRequest, AuthTenantGetRequest, AuthTenantId, AuthTenantQuotas,
        AuthTenantStateRequest, AuthTenantUpdateRequest, AuthTenantsListRequest,
    },
    CursorQuery,
};

use crate::{
    app::{connect_authenticated_cli_client, native_auth},
    cli::*,
    output,
};

fn idempotency_key() -> AuthIdempotencyKey {
    AuthIdempotencyKey(Ulid::generate_for(IdKind::IdempotencyKey))
}

fn build_quotas(
    max_storage_bytes: Option<u64>,
    max_memory_bytes: Option<u64>,
    max_connections: Option<u64>,
    max_streams: Option<u64>,
    max_consumers: Option<u64>,
) -> Option<AuthTenantQuotas> {
    if max_storage_bytes.is_none()
        && max_memory_bytes.is_none()
        && max_connections.is_none()
        && max_streams.is_none()
        && max_consumers.is_none()
    {
        return None;
    }
    Some(AuthTenantQuotas {
        max_storage_bytes: max_storage_bytes.map(Uint64),
        max_memory_bytes: max_memory_bytes.map(Uint64),
        max_connections: max_connections.map(Uint64),
        max_streams: max_streams.map(Uint64),
        max_consumers: max_consumers.map(Uint64),
        extra: Default::default(),
    })
}

const TENANT_COLUMNS: &[output::Column<'_>] = &[
    output::col("ID", "tenantId"),
    output::col("Title", "title"),
    output::col("Kind", "kind"),
    output::col("State", "state"),
    output::muted("Rev", "revision"),
];

pub(super) async fn run(format: OutputFormat, command: TenantsCommand) -> miette::Result<()> {
    if let TenantsCommand::Use(args) = command {
        let next = if args.clear {
            None
        } else {
            args.tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "default")
                .map(str::to_owned)
        };
        native_auth::set_default_tenant(next.clone())?;
        let payload = serde_json::json!({
            "tenantId": next.as_deref().unwrap_or("default"),
        });
        return output::emit(format, &payload, |_| {
            match next {
                Some(ref tid) => println!("Default tenant set to {tid}."),
                None => println!("Default tenant reset to default."),
            }
            Ok(())
        });
    }

    let (_state, connected) = connect_authenticated_cli_client().await?;
    let client = trellis_runtime_apis::apps::trellis_cli::Client::from_generated(connected)
        .trellis_auth_v1();

    match command {
        TenantsCommand::Use(_) => unreachable!(),
        TenantsCommand::List(args) => {
            let page =
                (args.page.cursor.is_some() || args.page.limit.is_some()).then(|| CursorQuery {
                    cursor: args.page.cursor.clone(),
                    limit: args.page.limit,
                });
            let response = client
                .tenants_list(&AuthTenantsListRequest {
                    page,
                    search: args.search.map(AuthSearch),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |page| {
                output::table(output::list(page, "items"), TENANT_COLUMNS, "No tenants.")?;
                output::more_pages(page);
                Ok(())
            })
        }
        TenantsCommand::Get(args) => {
            let response = client
                .tenants_get(&AuthTenantGetRequest {
                    tenant_id: AuthTenantId(args.tenant_id),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |val| {
                let t = &val["tenant"];
                println!("Tenant: {}", t["tenantId"].as_str().unwrap_or_default());
                println!("Title:  {}", t["title"].as_str().unwrap_or_default());
                println!("Kind:   {}", t["kind"].as_str().unwrap_or_default());
                println!("State:  {}", t["state"].as_str().unwrap_or_default());
                if let Some(desc) = t["description"].as_str().filter(|s| !s.is_empty()) {
                    println!("Desc:   {desc}");
                }
                if let Some(counts) = t.get("counts").filter(|v| v.is_object()) {
                    println!(
                        "Counts: {} deployments, {} APIs, {} roles, {} clients",
                        counts["deployments"].as_str().unwrap_or("0"),
                        counts["apis"].as_str().unwrap_or("0"),
                        counts["roles"].as_str().unwrap_or("0"),
                        counts["clients"].as_str().unwrap_or("0"),
                    );
                }
                if let Some(usage) = t.get("usage").filter(|v| v.is_object()) {
                    println!(
                        "Usage:  {}B storage, {}B memory, {} streams, {} consumers, {} connections",
                        usage["storageBytes"].as_str().unwrap_or("0"),
                        usage["memoryBytes"].as_str().unwrap_or("0"),
                        usage["streams"].as_str().unwrap_or("0"),
                        usage["consumers"].as_str().unwrap_or("0"),
                        usage["connections"].as_str().unwrap_or("0"),
                    );
                }
                Ok(())
            })
        }
        TenantsCommand::Create(args) => {
            let quotas = build_quotas(
                args.max_storage_bytes,
                args.max_memory_bytes,
                args.max_connections,
                args.max_streams,
                args.max_consumers,
            );
            let response = client
                .tenants_create(&AuthTenantCreateRequest {
                    tenant_id: AuthTenantId(args.tenant_id),
                    title: AuthName(args.title),
                    description: Some(AuthDescription(args.description)),
                    quotas,
                    idempotency_key: idempotency_key(),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |val| {
                println!(
                    "Created tenant {} ({}).",
                    val["tenant"]["tenantId"].as_str().unwrap_or_default(),
                    val["tenant"]["title"].as_str().unwrap_or_default(),
                );
                Ok(())
            })
        }
        TenantsCommand::Update(args) => {
            let current = client
                .tenants_get(&AuthTenantGetRequest {
                    tenant_id: AuthTenantId(args.tenant_id.clone()),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?
                .tenant;
            let expected_revision = args.revision.map(Uint64).unwrap_or(*current.revision);
            let title = args.title.map(AuthName).unwrap_or(current.title);
            let description = args
                .description
                .map(AuthDescription)
                .or(Some(current.description));
            let quotas = if args.clear_quotas {
                None
            } else {
                build_quotas(
                    args.max_storage_bytes,
                    args.max_memory_bytes,
                    args.max_connections,
                    args.max_streams,
                    args.max_consumers,
                )
                .or(current.quotas)
            };
            let response = client
                .tenants_update(&AuthTenantUpdateRequest {
                    tenant_id: AuthTenantId(args.tenant_id),
                    expected_revision,
                    title,
                    description,
                    quotas,
                    idempotency_key: idempotency_key(),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |val| {
                println!(
                    "Updated tenant {} (rev {}).",
                    val["tenant"]["tenantId"].as_str().unwrap_or_default(),
                    val["tenant"]["revision"].as_str().unwrap_or_default(),
                );
                Ok(())
            })
        }
        TenantsCommand::Enable(args) => {
            let expected_revision = match args.revision {
                Some(r) => Uint64(r),
                None => {
                    *client
                        .tenants_get(&AuthTenantGetRequest {
                            tenant_id: AuthTenantId(args.tenant_id.clone()),
                            extra: Default::default(),
                        })
                        .await
                        .map_err(|error| miette::miette!("{error}"))?
                        .tenant
                        .revision
                }
            };
            let response = client
                .tenants_enable(&AuthTenantStateRequest {
                    tenant_id: AuthTenantId(args.tenant_id.clone()),
                    expected_revision,
                    idempotency_key: idempotency_key(),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |_| {
                println!("Enabled tenant {}.", args.tenant_id);
                Ok(())
            })
        }
        TenantsCommand::Disable(args) => {
            let expected_revision = match args.revision {
                Some(r) => Uint64(r),
                None => {
                    *client
                        .tenants_get(&AuthTenantGetRequest {
                            tenant_id: AuthTenantId(args.tenant_id.clone()),
                            extra: Default::default(),
                        })
                        .await
                        .map_err(|error| miette::miette!("{error}"))?
                        .tenant
                        .revision
                }
            };
            let response = client
                .tenants_disable(&AuthTenantStateRequest {
                    tenant_id: AuthTenantId(args.tenant_id.clone()),
                    expected_revision,
                    idempotency_key: idempotency_key(),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |_| {
                println!("Disabled tenant {}.", args.tenant_id);
                Ok(())
            })
        }
        TenantsCommand::Delete(args) => {
            let expected_revision = match args.revision {
                Some(r) => Uint64(r),
                None => {
                    *client
                        .tenants_get(&AuthTenantGetRequest {
                            tenant_id: AuthTenantId(args.tenant_id.clone()),
                            extra: Default::default(),
                        })
                        .await
                        .map_err(|error| miette::miette!("{error}"))?
                        .tenant
                        .revision
                }
            };
            let response = client
                .tenants_delete(&AuthTenantDeleteRequest {
                    tenant_id: AuthTenantId(args.tenant_id.clone()),
                    expected_revision,
                    idempotency_key: idempotency_key(),
                    extra: Default::default(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |_| {
                println!("Deleted tenant {}.", args.tenant_id);
                Ok(())
            })
        }
    }
}
