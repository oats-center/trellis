use futures_util::TryStreamExt as _;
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

fn merge_update_quotas(
    current: Option<AuthTenantQuotas>,
    args: &TenantsUpdateArgs,
) -> Option<AuthTenantQuotas> {
    let any_quota_flag = args.max_storage_bytes.is_some()
        || args.max_memory_bytes.is_some()
        || args.max_connections.is_some()
        || args.max_streams.is_some()
        || args.max_consumers.is_some();

    if args.clear_quotas {
        // Explicit AuthTenantQuotas tells the server to clear quotas_json back
        // to unlimited (sending None leaves existing quotas unchanged). Any
        // quota flag passed alongside --clear-quotas sets that cap on top of
        // the cleared baseline.
        return Some(AuthTenantQuotas {
            max_storage_bytes: args.max_storage_bytes.map(Uint64),
            max_memory_bytes: args.max_memory_bytes.map(Uint64),
            max_connections: args.max_connections.map(Uint64),
            max_streams: args.max_streams.map(Uint64),
            max_consumers: args.max_consumers.map(Uint64),
            extra: Default::default(),
        });
    }

    if !any_quota_flag {
        return None;
    }

    let base = current.unwrap_or(AuthTenantQuotas {
        max_storage_bytes: None,
        max_memory_bytes: None,
        max_connections: None,
        max_streams: None,
        max_consumers: None,
        extra: Default::default(),
    });
    Some(AuthTenantQuotas {
        max_storage_bytes: args
            .max_storage_bytes
            .map(Uint64)
            .or(base.max_storage_bytes),
        max_memory_bytes: args.max_memory_bytes.map(Uint64).or(base.max_memory_bytes),
        max_connections: args.max_connections.map(Uint64).or(base.max_connections),
        max_streams: args.max_streams.map(Uint64).or(base.max_streams),
        max_consumers: args.max_consumers.map(Uint64).or(base.max_consumers),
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
            let input = AuthTenantsListRequest {
                page: (args.page.cursor.is_some() || args.page.limit.is_some()).then(|| {
                    CursorQuery {
                        cursor: args.page.cursor.clone(),
                        limit: args.page.limit,
                    }
                }),
                search: args.search.map(AuthSearch),
                extra: Default::default(),
            };
            if args.page.all {
                let items = client.tenants_list_items(input);
                if output::is_json(format) {
                    return output::print_json_stream(items).await;
                }
                let collected = items
                    .map_err(|error| miette::miette!("{error}"))
                    .try_collect::<Vec<_>>()
                    .await?;
                output::table(&collected, TENANT_COLUMNS, "No tenants.")
            } else {
                let response = client
                    .tenants_list(&input)
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |page| {
                    output::table(output::list(page, "items"), TENANT_COLUMNS, "No tenants.")?;
                    output::more_pages(page);
                    Ok(())
                })
            }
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
            let quotas = merge_update_quotas(current.quotas, &args);
            let title = args.title.map(AuthName).unwrap_or(current.title);
            let description = args
                .description
                .map(AuthDescription)
                .or(Some(current.description));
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

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_update_args() -> TenantsUpdateArgs {
        TenantsUpdateArgs {
            tenant_id: "krishi-dev".into(),
            title: None,
            description: None,
            max_storage_bytes: None,
            max_memory_bytes: None,
            max_connections: None,
            max_streams: None,
            max_consumers: None,
            clear_quotas: false,
            revision: None,
        }
    }

    #[test]
    fn merge_update_quotas_clears_merges_and_preserves() {
        let existing = Some(AuthTenantQuotas {
            max_storage_bytes: Some(Uint64(10_000)),
            max_memory_bytes: Some(Uint64(2_000)),
            max_connections: Some(Uint64(100)),
            max_streams: Some(Uint64(20)),
            max_consumers: Some(Uint64(40)),
            extra: Default::default(),
        });

        // No quota flags: send None so server keeps existing quotas untouched.
        assert!(merge_update_quotas(existing.clone(), &empty_update_args()).is_none());

        // Partial update merges onto existing quotas without wiping untouched caps.
        let mut partial = empty_update_args();
        partial.max_streams = Some(50);
        let merged = merge_update_quotas(existing.clone(), &partial).expect("merged quotas");
        assert_eq!(merged.max_storage_bytes, Some(Uint64(10_000)));
        assert_eq!(merged.max_memory_bytes, Some(Uint64(2_000)));
        assert_eq!(merged.max_connections, Some(Uint64(100)));
        assert_eq!(merged.max_streams, Some(Uint64(50)));
        assert_eq!(merged.max_consumers, Some(Uint64(40)));

        // --clear-quotas sends Some(all None) so the server clears quotas_json.
        let mut clear = empty_update_args();
        clear.clear_quotas = true;
        let cleared = merge_update_quotas(existing.clone(), &clear).expect("cleared quotas");
        assert!(cleared.max_storage_bytes.is_none());
        assert!(cleared.max_memory_bytes.is_none());
        assert!(cleared.max_connections.is_none());
        assert!(cleared.max_streams.is_none());
        assert!(cleared.max_consumers.is_none());

        // --clear-quotas plus a flag resets all other caps and sets the named one.
        let mut clear_and_set = empty_update_args();
        clear_and_set.clear_quotas = true;
        clear_and_set.max_connections = Some(25);
        let reset =
            merge_update_quotas(existing, &clear_and_set).expect("cleared quotas with override");
        assert!(reset.max_storage_bytes.is_none());
        assert!(reset.max_memory_bytes.is_none());
        assert_eq!(reset.max_connections, Some(Uint64(25)));
        assert!(reset.max_streams.is_none());
        assert!(reset.max_consumers.is_none());
    }
}
