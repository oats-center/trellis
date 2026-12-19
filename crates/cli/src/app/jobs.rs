use futures_util::TryStreamExt as _;
use serde_json::Value;
use trellis_runtime_apis::{
    __types::trellis::{
        JobsCancelRequest, JobsCancelRequestId, JobsCancelRequestReason, JobsDismissDLQRequest,
        JobsDismissDLQRequestId, JobsDismissDLQRequestReason, JobsInspectRequest,
        JobsInspectRequestId, JobsListDLQRequest, JobsListDLQRequestService,
        JobsListDLQRequestType, JobsListSchedulesRequest, JobsOverrideScheduleRequest,
        JobsQueryRequest, JobsQueryRequestService, JobsQueryRequestState, JobsQueryRequestType,
        JobsReplayDLQRequest, JobsReplayDLQRequestId, JobsReplayDLQRequestReason, JobsRetryRequest,
        JobsRetryRequestId, JobsRetryRequestReason, JobsScheduleKeyRequest,
        JobsTriggerScheduleRequest,
    },
    CursorQuery, Uint64,
};

use crate::{app::connect_authenticated_cli_client, cli::*, output};

fn page(args: &PageArgs) -> Option<CursorQuery> {
    (args.cursor.is_some() || args.limit.is_some()).then(|| CursorQuery {
        cursor: args.cursor.clone(),
        limit: args.limit,
    })
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or("")
}

fn parse_job_state(raw: &str) -> miette::Result<JobsQueryRequestState> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending" => Ok(JobsQueryRequestState::Pending),
        "active" => Ok(JobsQueryRequestState::Active),
        "retry" => Ok(JobsQueryRequestState::Retry),
        "completed" => Ok(JobsQueryRequestState::Completed),
        "failed" => Ok(JobsQueryRequestState::Failed),
        "cancelled" => Ok(JobsQueryRequestState::Cancelled),
        "skipped" => Ok(JobsQueryRequestState::Skipped),
        "stale" => Ok(JobsQueryRequestState::Stale),
        "expired" => Ok(JobsQueryRequestState::Expired),
        "dead" => Ok(JobsQueryRequestState::Dead),
        "dismissed" => Ok(JobsQueryRequestState::Dismissed),
        other => {
            miette::bail!(
                "unknown job state '{other}'; expected pending, active, retry, completed, failed, cancelled, skipped, stale, expired, dead, or dismissed"
            );
        }
    }
}

const JOB_COLUMNS: &[output::Column<'_>] = &[
    output::muted("ID", "id"),
    output::col("Service", "service"),
    output::col("Type", "type"),
    output::state_col("State", "state"),
    output::time_col("Updated", "updatedAt"),
];

pub(super) async fn run(format: OutputFormat, command: JobsCommand) -> miette::Result<()> {
    let (_state, connected) = connect_authenticated_cli_client().await?;
    let client = trellis_runtime_apis::apps::trellis_cli::Client::from_generated(connected)
        .trellis_jobs_v1();
    match command {
        JobsCommand::List(args) => {
            let states = if args.state.is_empty() {
                None
            } else {
                Some(
                    args.state
                        .iter()
                        .map(|s| parse_job_state(s))
                        .collect::<miette::Result<Vec<_>>>()?,
                )
            };
            let input = JobsQueryRequest {
                root_job_id: None,
                tenant_id: crate::app::native_auth::active_tenant(),
                group_by: None,
                page: page(&args.page),
                queue_key: None,
                runtime_band: None,
                search: args.search,
                service: args.service.map(JobsQueryRequestService),
                sort: None,
                state: states,
                trigger: None,
                r#type: args.job_type.map(JobsQueryRequestType),
                window: None,
                extra: crate::app::native_auth::active_tenant_extra(),
            };
            if args.page.all {
                let items = client.query_items(input);
                if output::is_json(format) {
                    return output::print_json_stream(items).await;
                }
                let collected = items
                    .map_err(|error| miette::miette!("{error}"))
                    .try_collect::<Vec<_>>()
                    .await?;
                output::table(&collected, JOB_COLUMNS, "No jobs.")
            } else {
                let response = client
                    .query(&input)
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |page| {
                    output::table(output::list(page, "items"), JOB_COLUMNS, "No jobs.")?;
                    output::more_pages(page);
                    Ok(())
                })
            }
        }
        JobsCommand::Inspect(args) => {
            let response = client
                .inspect(&JobsInspectRequest {
                    tenant_id: crate::app::native_auth::active_tenant(),
                    id: JobsInspectRequestId(args.id),
                    extra: crate::app::native_auth::active_tenant_extra(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |value| {
                let job = value.get("job").unwrap_or(value);
                output::Details::new(str_field(job, "id"))
                    .field("Service", str_field(job, "service"))
                    .field("Type", str_field(job, "type"))
                    .state("State", str_field(job, "state"))
                    .time("Created", str_field(job, "createdAt"))
                    .time("Updated", str_field(job, "updatedAt"))
                    .field("Last error", str_field(job, "lastError"))
                    .print();
                Ok(())
            })
        }
        JobsCommand::Retry(args) => {
            let id = args.id.clone();
            let response = client
                .retry(&JobsRetryRequest {
                    id: JobsRetryRequestId(args.id),
                    reason: args.reason.map(JobsRetryRequestReason),
                    extra: crate::app::native_auth::active_tenant_extra(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |_| {
                output::success(format!("Retried job {id}"));
                Ok(())
            })
        }
        JobsCommand::Cancel(args) => {
            let id = args.id.clone();
            let response = client
                .cancel(&JobsCancelRequest {
                    id: JobsCancelRequestId(args.id),
                    reason: args.reason.map(JobsCancelRequestReason),
                    extra: crate::app::native_auth::active_tenant_extra(),
                })
                .await
                .map_err(|error| miette::miette!("{error}"))?;
            output::emit(format, &response, |_| {
                output::success(format!("Cancelled job {id}"));
                Ok(())
            })
        }
        JobsCommand::Dlq(dlq) => match dlq {
            JobsDlqCommand::List(args) => {
                let input = JobsListDLQRequest {
                    tenant_id: crate::app::native_auth::active_tenant(),
                    page: page(&args.page),
                    service: args.service.map(JobsListDLQRequestService),
                    since: args.since,
                    r#type: args.job_type.map(JobsListDLQRequestType),
                    extra: crate::app::native_auth::active_tenant_extra(),
                };
                if args.page.all {
                    let items = client.list_dlq_items(input);
                    if output::is_json(format) {
                        return output::print_json_stream(items).await;
                    }
                    let collected = items
                        .map_err(|error| miette::miette!("{error}"))
                        .try_collect::<Vec<_>>()
                        .await?;
                    output::table(&collected, JOB_COLUMNS, "No dead-lettered jobs.")
                } else {
                    let response = client
                        .list_dlq(&input)
                        .await
                        .map_err(|error| miette::miette!("{error}"))?;
                    output::emit(format, &response, |page| {
                        output::table(
                            output::list(page, "items"),
                            JOB_COLUMNS,
                            "No dead-lettered jobs.",
                        )?;
                        output::more_pages(page);
                        Ok(())
                    })
                }
            }
            JobsDlqCommand::Replay(args) => {
                let id = args.id.clone();
                let response = client
                    .replay_dlq(&JobsReplayDLQRequest {
                        id: JobsReplayDLQRequestId(args.id),
                        reason: args.reason.map(JobsReplayDLQRequestReason),
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Replayed dead-lettered job {id}"));
                    Ok(())
                })
            }
            JobsDlqCommand::Dismiss(args) => {
                let id = args.id.clone();
                let response = client
                    .dismiss_dlq(&JobsDismissDLQRequest {
                        id: JobsDismissDLQRequestId(args.id),
                        reason: args.reason.map(JobsDismissDLQRequestReason),
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Dismissed dead-lettered job {id}"));
                    Ok(())
                })
            }
        },
        JobsCommand::Schedules(sub) => match sub {
            JobsSchedulesCommand::List(args) => {
                let response = client
                    .list_schedules(&JobsListSchedulesRequest {
                        tenant_id: crate::app::native_auth::active_tenant(),
                        service: args.service,
                        job_type: args.job_type,
                        paused: args.paused,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |value| {
                    let cols = &[
                        output::col("Service", "service"),
                        output::col("Job", "jobType"),
                        output::col("Cron", "cron"),
                        output::col("EveryMs", "everyMs"),
                        output::col("Paused", "paused"),
                        output::col("Overridden", "overridden"),
                        output::time_col("Next Run", "nextRunAt"),
                    ];
                    output::table(output::list(value, "schedules"), cols, "No scheduled jobs.")
                })
            }
            JobsSchedulesCommand::Inspect(args) => {
                let response = client
                    .inspect_schedule(&JobsScheduleKeyRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |value| {
                    let s = value.get("schedule").unwrap_or(value);
                    output::Details::new(format!(
                        "{}:{}",
                        str_field(s, "service"),
                        str_field(s, "jobType")
                    ))
                    .field("Deployment", str_field(s, "deploymentId"))
                    .field("Cron", str_field(s, "cron"))
                    .field("Timezone", str_field(s, "timezone"))
                    .field("Overlap", str_field(s, "overlap"))
                    .field("Misfire", str_field(s, "misfire"))
                    .field("Next run", str_field(s, "nextRunAt"))
                    .field("Last run", str_field(s, "lastRunAt"))
                    .field("Last job", str_field(s, "lastJobId"))
                    .print();
                    Ok(())
                })
            }
            JobsSchedulesCommand::Pause(args) => {
                let label = format!("{}:{}", args.service, args.job_type);
                let response = client
                    .pause_schedule(&JobsScheduleKeyRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Paused schedule {label}"));
                    Ok(())
                })
            }
            JobsSchedulesCommand::Resume(args) => {
                let label = format!("{}:{}", args.service, args.job_type);
                let response = client
                    .resume_schedule(&JobsScheduleKeyRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Resumed schedule {label}"));
                    Ok(())
                })
            }
            JobsSchedulesCommand::Trigger(args) => {
                let label = format!("{}:{}", args.service, args.job_type);
                let response = client
                    .trigger_schedule(&JobsTriggerScheduleRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        reason: args.reason,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                let job_id = response.job_id.clone();
                output::emit(format, &response, |_| {
                    output::success(format!("Triggered schedule {label} -> job {job_id}"));
                    Ok(())
                })
            }
            JobsSchedulesCommand::Override(args) => {
                let label = format!("{}:{}", args.service, args.job_type);
                let response = client
                    .override_schedule(&JobsOverrideScheduleRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        cron: args.cron,
                        timezone: args.timezone,
                        every_ms: args.every_ms.map(Uint64),
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Updated schedule override for {label}"));
                    Ok(())
                })
            }
            JobsSchedulesCommand::Reset(args) => {
                let label = format!("{}:{}", args.service, args.job_type);
                let response = client
                    .reset_schedule(&JobsScheduleKeyRequest {
                        service: args.service,
                        job_type: args.job_type,
                        deployment_id: args.deployment,
                        extra: crate::app::native_auth::active_tenant_extra(),
                    })
                    .await
                    .map_err(|error| miette::miette!("{error}"))?;
                output::emit(format, &response, |_| {
                    output::success(format!("Reset schedule override for {label}"));
                    Ok(())
                })
            }
        },
    }
}
