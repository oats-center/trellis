//! Schedule query and operator control RPC handlers on [`JobsQuery`].

use std::sync::Arc;

use trellis_runtime_apis::types::{
    JobScheduleMisfirePolicy, JobScheduleOverlapPolicy, JobScheduleView, JobsListSchedulesRequest,
    JobsListSchedulesResponse, JobsOverrideScheduleRequest, JobsScheduleKeyRequest,
    JobsScheduleResponse, JobsTriggerScheduleRequest, JobsTriggerScheduleResponse,
};
use trellis_runtime_support::schedule::{parse_timezone, validate_interval_ms, CronSchedule};

use crate::query::{JobsQuery, JobsQueryError};
use crate::scheduler::{
    enqueue_scheduled_job, format_epoch_ms, now_epoch_ms, sync_active_schedules,
};
use crate::storage::{JobScheduleRecord, ListSchedulesFilter};

fn record_to_wire(record: JobScheduleRecord) -> JobScheduleView {
    let overridden = record.is_overridden();
    let (eff_cron, eff_every, eff_tz) = record.effective_cadence();
    let cron = eff_cron.map(str::to_owned);
    let timezone = if cron.is_some() {
        Some(eff_tz.to_owned())
    } else {
        None
    };
    let overlap = match record.overlap.as_str() {
        "queue" => JobScheduleOverlapPolicy::Queue,
        _ => JobScheduleOverlapPolicy::Skip,
    };
    let misfire = match record.misfire.as_str() {
        "coalesce" => JobScheduleMisfirePolicy::Coalesce,
        _ => JobScheduleMisfirePolicy::Skip,
    };
    JobScheduleView {
        deployment_id: record.deployment_id,
        service: record.service,
        job_type: record.job_type,
        resource_id: record.resource_id,
        cron,
        timezone,
        every_ms: eff_every.map(trellis_runtime_apis::Uint64),
        default_cron: record.default_cron,
        default_timezone: record.default_timezone,
        default_every_ms: record.default_every_ms.map(trellis_runtime_apis::Uint64),
        overridden,
        overlap,
        misfire,
        paused: record.paused,
        next_run_at: record.next_run_at_ms.map(format_epoch_ms),
        last_run_at: record.last_run_at_ms.map(format_epoch_ms),
        last_job_id: record.last_job_id,
        total_runs: trellis_runtime_apis::Uint64(record.total_runs),
        total_skipped_overlap: trellis_runtime_apis::Uint64(record.total_skipped_overlap),
        total_skipped_misfire: trellis_runtime_apis::Uint64(record.total_skipped_misfire),
        updated_at: format_epoch_ms(record.updated_at_ms),
        extra: Default::default(),
    }
}

impl JobsQuery {
    async fn sync_schedules_best_effort(&self) {
        let store = Arc::new(self.store.clone());
        if let Err(error) = sync_active_schedules(&store, &self.resource_resolver).await {
            tracing::debug!(%error, "on-demand schedule sync failed; serving persisted view");
        }
    }

    async fn sync_schedules_authoritative(&self) -> Result<(), JobsQueryError> {
        let store = Arc::new(self.store.clone());
        sync_active_schedules(&store, &self.resource_resolver)
            .await
            .map_err(|details| JobsQueryError::ProjectionStore { details })
    }

    pub async fn list_schedules(
        &self,
        request: &JobsListSchedulesRequest,
    ) -> Result<JobsListSchedulesResponse, JobsQueryError> {
        self.sync_schedules_best_effort().await;
        let filter = ListSchedulesFilter {
            service: request.service.clone(),
            job_type: request.job_type.clone(),
            paused: request.paused,
            include_inactive: false,
        };
        let store = self.store.clone();
        let rows = tokio::task::spawn_blocking(move || store.list_schedules(&filter))
            .await
            .map_err(|error| JobsQueryError::ProjectionStore {
                details: error.to_string(),
            })?
            .map_err(|error| JobsQueryError::ProjectionStore {
                details: error.to_string(),
            })?;
        Ok(JobsListSchedulesResponse {
            schedules: rows.into_iter().map(record_to_wire).collect(),
            extra: Default::default(),
        })
    }

    pub async fn inspect_schedule(
        &self,
        request: &JobsScheduleKeyRequest,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.sync_schedules_best_effort().await;
        let record = self
            .load_schedule(
                &request.service,
                &request.job_type,
                request.deployment_id.as_deref(),
            )
            .await?;
        Ok(JobsScheduleResponse {
            schedule: record_to_wire(record),
            extra: Default::default(),
        })
    }

    pub async fn pause_schedule(
        &self,
        request: &JobsScheduleKeyRequest,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.set_schedule_paused(request, true).await
    }

    pub async fn resume_schedule(
        &self,
        request: &JobsScheduleKeyRequest,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.set_schedule_paused(request, false).await
    }

    async fn set_schedule_paused(
        &self,
        request: &JobsScheduleKeyRequest,
        paused: bool,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.sync_schedules_authoritative().await?;
        let current = self
            .load_schedule(
                &request.service,
                &request.job_type,
                request.deployment_id.as_deref(),
            )
            .await?;
        if !current.active {
            return Err(JobsQueryError::JobStateConflict {
                key: format!("{}:{}", current.service, current.job_type),
                expected: "active".into(),
                actual: "inactive".into(),
            });
        }
        let now_ms = now_epoch_ms();
        let store = self.store.clone();
        let deployment_id = current.deployment_id.clone();
        let job_type = current.job_type.clone();
        let updated = tokio::task::spawn_blocking(move || {
            store.set_schedule_paused(&deployment_id, &job_type, paused, now_ms)
        })
        .await
        .map_err(|error| JobsQueryError::ProjectionStore {
            details: error.to_string(),
        })?
        .map_err(|error| match error {
            crate::storage::SqliteJobsStoreError::Validation { field, details } => {
                JobsQueryError::Validation { field, details }
            }
            other => JobsQueryError::ProjectionStore {
                details: other.to_string(),
            },
        })?
        .ok_or_else(|| JobsQueryError::JobNotFound {
            key: format!("{}:{}", request.service, request.job_type),
        })?;
        Ok(JobsScheduleResponse {
            schedule: record_to_wire(updated),
            extra: Default::default(),
        })
    }

    pub async fn trigger_schedule(
        &self,
        request: &JobsTriggerScheduleRequest,
    ) -> Result<JobsTriggerScheduleResponse, JobsQueryError> {
        self.sync_schedules_authoritative().await?;
        let current = self
            .load_schedule(
                &request.service,
                &request.job_type,
                request.deployment_id.as_deref(),
            )
            .await?;
        if !current.active {
            return Err(JobsQueryError::JobStateConflict {
                key: format!("{}:{}", current.service, current.job_type),
                expected: "active".into(),
                actual: "inactive".into(),
            });
        }
        let now_ms = now_epoch_ms();
        let job_id = enqueue_scheduled_job(&self.jobs_runtime, &current, now_ms, None)
            .await
            .map_err(|details| JobsQueryError::PublishEvent {
                subject: current.publish_prefix.clone(),
                details,
            })?;
        let store = self.store.clone();
        let deployment_id = current.deployment_id.clone();
        let job_type = current.job_type.clone();
        let job_id_for_store = job_id.clone();
        let updated = tokio::task::spawn_blocking(move || {
            store.record_schedule_manual_trigger(
                &deployment_id,
                &job_type,
                &job_id_for_store,
                now_ms,
            )
        })
        .await
        .map_err(|error| JobsQueryError::ProjectionStore {
            details: error.to_string(),
        })?
        .map_err(|error| match error {
            crate::storage::SqliteJobsStoreError::Validation { field, details } => {
                JobsQueryError::Validation { field, details }
            }
            other => JobsQueryError::ProjectionStore {
                details: other.to_string(),
            },
        })?
        .unwrap_or(current);
        Ok(JobsTriggerScheduleResponse {
            job_id,
            schedule: record_to_wire(updated),
            extra: Default::default(),
        })
    }

    pub async fn override_schedule(
        &self,
        request: &JobsOverrideScheduleRequest,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.sync_schedules_authoritative().await?;
        let current = self
            .load_schedule(
                &request.service,
                &request.job_type,
                request.deployment_id.as_deref(),
            )
            .await?;
        if !current.active {
            return Err(JobsQueryError::JobStateConflict {
                key: format!("{}:{}", current.service, current.job_type),
                expected: "active".into(),
                actual: "inactive".into(),
            });
        }

        let (override_cron, override_timezone, override_every_ms) = match (
            request.cron.as_deref(),
            request.every_ms.map(|value| value.0),
            request.timezone.as_deref(),
        ) {
            (Some(_), Some(_), _) => {
                return Err(JobsQueryError::Validation {
                    field: "cron",
                    details: "cannot specify both cron and everyMs".into(),
                });
            }
            (None, Some(every_ms), Some(_)) => {
                let _ = every_ms;
                return Err(JobsQueryError::Validation {
                    field: "timezone",
                    details: "timezone cannot be combined with everyMs".into(),
                });
            }
            (None, Some(every_ms), None) => {
                validate_interval_ms(every_ms).map_err(|error| JobsQueryError::Validation {
                    field: "everyMs",
                    details: error.to_string(),
                })?;
                (None, None, Some(every_ms))
            }
            (Some(cron), None, tz) => {
                CronSchedule::parse(cron).map_err(|error| JobsQueryError::Validation {
                    field: "cron",
                    details: error.to_string(),
                })?;
                if let Some(tz) = tz {
                    parse_timezone(tz).map_err(|error| JobsQueryError::Validation {
                        field: "timezone",
                        details: error.to_string(),
                    })?;
                }
                (Some(cron.to_owned()), tz.map(str::to_owned), None)
            }
            (None, None, Some(tz)) => {
                if current.override_cron.is_none() && current.default_cron.is_none() {
                    return Err(JobsQueryError::Validation {
                        field: "timezone",
                        details: "timezone override requires a cron schedule".into(),
                    });
                }
                parse_timezone(tz).map_err(|error| JobsQueryError::Validation {
                    field: "timezone",
                    details: error.to_string(),
                })?;
                (current.override_cron.clone(), Some(tz.to_owned()), None)
            }
            (None, None, None) => {
                return Err(JobsQueryError::Validation {
                    field: "cron",
                    details: "must specify cron, timezone, or everyMs".into(),
                });
            }
        };

        let now_ms = now_epoch_ms();
        let store = self.store.clone();
        let deployment_id = current.deployment_id.clone();
        let job_type = current.job_type.clone();
        let updated = tokio::task::spawn_blocking(move || {
            store.set_schedule_override(
                &deployment_id,
                &job_type,
                override_cron,
                override_timezone,
                override_every_ms,
                now_ms,
            )
        })
        .await
        .map_err(|error| JobsQueryError::ProjectionStore {
            details: error.to_string(),
        })?
        .map_err(|error| match error {
            crate::storage::SqliteJobsStoreError::Validation { field, details } => {
                JobsQueryError::Validation { field, details }
            }
            other => JobsQueryError::ProjectionStore {
                details: other.to_string(),
            },
        })?
        .ok_or_else(|| JobsQueryError::JobNotFound {
            key: format!("{}:{}", request.service, request.job_type),
        })?;
        Ok(JobsScheduleResponse {
            schedule: record_to_wire(updated),
            extra: Default::default(),
        })
    }

    pub async fn reset_schedule(
        &self,
        request: &JobsScheduleKeyRequest,
    ) -> Result<JobsScheduleResponse, JobsQueryError> {
        self.sync_schedules_authoritative().await?;
        let current = self
            .load_schedule(
                &request.service,
                &request.job_type,
                request.deployment_id.as_deref(),
            )
            .await?;
        if !current.active {
            return Err(JobsQueryError::JobStateConflict {
                key: format!("{}:{}", current.service, current.job_type),
                expected: "active".into(),
                actual: "inactive".into(),
            });
        }
        let now_ms = now_epoch_ms();
        let store = self.store.clone();
        let deployment_id = current.deployment_id.clone();
        let job_type = current.job_type.clone();
        let updated = tokio::task::spawn_blocking(move || {
            store.reset_schedule_override(&deployment_id, &job_type, now_ms)
        })
        .await
        .map_err(|error| JobsQueryError::ProjectionStore {
            details: error.to_string(),
        })?
        .map_err(|error| match error {
            crate::storage::SqliteJobsStoreError::Validation { field, details } => {
                JobsQueryError::Validation { field, details }
            }
            other => JobsQueryError::ProjectionStore {
                details: other.to_string(),
            },
        })?
        .ok_or_else(|| JobsQueryError::JobNotFound {
            key: format!("{}:{}", request.service, request.job_type),
        })?;
        Ok(JobsScheduleResponse {
            schedule: record_to_wire(updated),
            extra: Default::default(),
        })
    }

    async fn load_schedule(
        &self,
        service: &str,
        job_type: &str,
        deployment_id: Option<&str>,
    ) -> Result<JobScheduleRecord, JobsQueryError> {
        let store = self.store.clone();
        let service_owned = service.to_owned();
        let job_type_owned = job_type.to_owned();
        let deployment_owned = deployment_id.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            store.get_schedule(&service_owned, &job_type_owned, deployment_owned.as_deref())
        })
        .await
        .map_err(|error| JobsQueryError::ProjectionStore {
            details: error.to_string(),
        })?
        .map_err(|error| match error {
            crate::storage::SqliteJobsStoreError::Validation { field, details } => {
                JobsQueryError::Validation { field, details }
            }
            other => JobsQueryError::ProjectionStore {
                details: other.to_string(),
            },
        })?
        .ok_or_else(|| JobsQueryError::JobNotFound {
            key: format!("{service}:{job_type}"),
        })
    }
}
