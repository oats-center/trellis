use std::collections::{BTreeMap, BTreeSet};

use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sqlx::PgExecutor;
use trellis_protocol::{
    decode_pagination_cursor, encode_pagination_cursor, pagination_query_digest,
};
use trellis_runtime_apis::__types::trellis::HealthHeartbeatSampleChecksItem;
use trellis_runtime_apis::__types::CursorPageInfo;
use trellis_runtime_apis::types::{
    HealthInspectRequest, HealthInspectResponse, HealthInspectResponseHistoryItem,
    HealthInspectResponseHistoryItemChecksItem, HealthInspectResponseInstancesItem,
    HealthInspectResponseInstancesItemLatestSample, HealthInspectResponseParticipant,
    HealthInspectResponseProjection, HealthMetricsRequest, HealthMetricsResponse,
    HealthMetricsResponseProjection, HealthMetricsResponseSeriesItem,
    HealthMetricsResponseSeriesItemBucketsItem,
    HealthMetricsResponseSeriesItemBucketsItemChecksItem, HealthMetricsResponseSummary,
    HealthQueryRequest, HealthQueryResponse, HealthQueryResponseEntriesItem, HealthSummaryRequest,
    HealthSummaryResponse, Number, Uint64,
};

use super::store::{rfc3339, HealthStore, HealthStoreError};

#[derive(Debug)]
struct LatestRow {
    participant_kind: String,
    contract_id: String,
    instance_id: String,
    deployment_id: String,
    participant_name: String,
    contract_digest: String,
    reported_status: String,
    effective_status: String,
    observed_at_ns: i64,
    heartbeat_deadline_ns: i64,
    started_at: String,
    runtime: String,
    version: Option<String>,
    latest_sample_json: Value,
}

#[derive(Debug)]
struct ParticipantGroup {
    participant_kind: String,
    contract_id: String,
    participant_name: String,
    participant_name_observed_at: i64,
    online_instances: i64,
    offline_instances: i64,
    deployment_ids: BTreeSet<String>,
    contract_digests: BTreeSet<String>,
    has_degraded: bool,
    has_unhealthy: bool,
    last_seen_at_ns: i64,
    versions: BTreeSet<String>,
    runtimes: BTreeSet<String>,
}

impl ParticipantGroup {
    fn effective_status(&self) -> &'static str {
        if self.online_instances == 0 {
            "offline"
        } else if self.has_unhealthy {
            "unhealthy"
        } else if self.has_degraded || self.offline_instances > 0 {
            "degraded"
        } else {
            "healthy"
        }
    }
}

impl HealthStore {
    async fn filtered_groups(
        &self,
        request: &HealthQueryRequest,
        now_ns: i64,
    ) -> Result<Vec<ParticipantGroup>, HealthStoreError> {
        let rows = load_latest(&self.pool, &self.tenant_id, None).await?;
        let mut groups = BTreeMap::<(String, String), ParticipantGroup>::new();

        // Filter in memory until participant cardinality proves SQL composition necessary.
        for row in rows {
            if !matches_filter(request.participant_kinds.as_ref(), &row.participant_kind)
                || !matches_filter(request.contract_ids.as_ref(), &row.contract_id)
                || !matches_filter(request.deployment_ids.as_ref(), &row.deployment_id)
            {
                continue;
            }
            let effective_status = if row.heartbeat_deadline_ns <= now_ns {
                "offline"
            } else {
                row.effective_status.as_str()
            };
            let group = groups
                .entry((row.participant_kind.clone(), row.contract_id.clone()))
                .or_insert_with(|| ParticipantGroup {
                    participant_kind: row.participant_kind.clone(),
                    contract_id: row.contract_id.clone(),
                    participant_name: row.participant_name.clone(),
                    participant_name_observed_at: row.observed_at_ns,
                    online_instances: 0,
                    offline_instances: 0,
                    deployment_ids: BTreeSet::new(),
                    contract_digests: BTreeSet::new(),
                    has_degraded: false,
                    has_unhealthy: false,
                    last_seen_at_ns: row.observed_at_ns,
                    versions: BTreeSet::new(),
                    runtimes: BTreeSet::new(),
                });
            if row.observed_at_ns > group.participant_name_observed_at {
                group.participant_name = row.participant_name;
                group.participant_name_observed_at = row.observed_at_ns;
            }
            group.last_seen_at_ns = group.last_seen_at_ns.max(row.observed_at_ns);
            group.deployment_ids.insert(row.deployment_id);
            group.contract_digests.insert(row.contract_digest);
            if effective_status == "offline" {
                group.offline_instances += 1;
            } else {
                group.online_instances += 1;
                group.has_degraded |= effective_status == "degraded";
                group.has_unhealthy |= effective_status == "unhealthy";
            }
            if let Some(version) = row.version {
                group.versions.insert(version);
            }
            group.runtimes.insert(row.runtime);
        }

        let search = request
            .search
            .as_ref()
            .map(|value| value.as_ref().to_lowercase());
        Ok(groups
            .into_values()
            .filter(|group| {
                matches_filter(request.statuses.as_ref(), group.effective_status())
                    && search.as_ref().is_none_or(|search| {
                        group.participant_name.to_lowercase().contains(search)
                            || group.contract_id.to_lowercase().contains(search)
                    })
            })
            .collect())
    }

    pub(crate) async fn query(
        &self,
        request: &HealthQueryRequest,
        now_ns: i64,
    ) -> Result<HealthQueryResponse, HealthStoreError> {
        let mut entries = self
            .filtered_groups(request, now_ns)
            .await?
            .into_iter()
            .map(|group| {
                let effective_status = group.effective_status().to_string();
                Ok(HealthQueryResponseEntriesItem {
                    participant_kind: wire(group.participant_kind)?,
                    contract_id: group.contract_id,
                    participant_name: group.participant_name,
                    effective_status: wire(effective_status)?,
                    deployment_ids: group.deployment_ids.into_iter().map(Into::into).collect(),
                    contract_digests: group.contract_digests.into_iter().map(Into::into).collect(),
                    online_instances: Uint64(group.online_instances.try_into().unwrap_or_default()),
                    offline_instances: Uint64(
                        group.offline_instances.try_into().unwrap_or_default(),
                    ),
                    last_seen_at: rfc3339(group.last_seen_at_ns)?,
                    versions: group.versions.into_iter().collect(),
                    runtimes: group.runtimes.into_iter().collect(),
                    extra: Default::default(),
                })
            })
            .collect::<Result<Vec<_>, HealthStoreError>>()?;
        entries.sort_by(|left, right| {
            left.participant_kind
                .as_str()
                .cmp(right.participant_kind.as_str())
                .then_with(|| left.contract_id.cmp(&right.contract_id))
        });
        let query_digest = query_digest(request)?;
        let after = request
            .page
            .as_ref()
            .and_then(|page| page.cursor.as_deref())
            .map(|cursor| decode_cursor(cursor, &query_digest))
            .transpose()?;
        if let Some(after) = after {
            entries.retain(|entry| {
                (entry.participant_kind.as_str(), entry.contract_id.as_str())
                    > (after.0.as_str(), after.1.as_str())
            });
        }
        let limit = request
            .page
            .as_ref()
            .and_then(|page| page.limit)
            .unwrap_or(50);
        if limit == 0 || limit > 200 {
            return Err(HealthStoreError::InvalidPagination);
        }
        let has_more = entries.len() > limit as usize;
        entries.truncate(limit as usize);
        let next_cursor = has_more
            .then(|| entries.last())
            .flatten()
            .map(|entry| encode_cursor(&query_digest, entry))
            .transpose()?;
        Ok(HealthQueryResponse {
            items: entries,
            page: CursorPageInfo { next_cursor },
        })
    }

    pub(crate) async fn summary(
        &self,
        request: &HealthSummaryRequest,
        now_ns: i64,
    ) -> Result<HealthSummaryResponse, HealthStoreError> {
        let query_request: HealthQueryRequest =
            serde_json::from_value(serde_json::to_value(request)?)?;
        let count = self.filtered_groups(&query_request, now_ns).await?.len();
        let projection = projection_meta(&self.pool, &self.tenant_id).await?;
        Ok(HealthSummaryResponse {
            as_of: rfc3339(now_ns)?,
            count: Uint64(count.try_into().unwrap_or(u64::MAX)),
            projection: trellis_runtime_apis::types::HealthQueryResponseProjection {
                last_stream_sequence: Uint64(
                    projection
                        .last_stream_sequence
                        .try_into()
                        .unwrap_or_default(),
                ),
                revision: Uint64(projection.revision.try_into().unwrap_or_default()),
                gap_detected: projection.gap_detected,
                retained_from: projection.retained_from,
                complete_since: projection.complete_since,
                extra: Default::default(),
            },
            extra: Default::default(),
        })
    }

    pub(crate) async fn inspect(
        &self,
        request: &HealthInspectRequest,
        now_ns: i64,
    ) -> Result<Option<HealthInspectResponse>, HealthStoreError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let mut rows = load_latest(&mut *tx, &self.tenant_id, Some(request)).await?;
        if rows.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }
        rows.sort_by(|left, right| left.instance_id.cmp(&right.instance_id));

        let mut online_instances = 0;
        let mut offline_instances = 0;
        let mut has_degraded = false;
        let mut has_unhealthy = false;
        let mut participant_name = rows[0].participant_name.clone();
        let mut participant_name_observed_at = rows[0].observed_at_ns;
        let mut instances = Vec::with_capacity(rows.len());
        for row in &rows {
            let effective_status = if row.heartbeat_deadline_ns <= now_ns {
                "offline"
            } else {
                row.effective_status.as_str()
            };
            if effective_status == "offline" {
                offline_instances += 1;
            } else {
                online_instances += 1;
                has_degraded |= effective_status == "degraded";
                has_unhealthy |= effective_status == "unhealthy";
            }
            if row.observed_at_ns > participant_name_observed_at {
                participant_name = row.participant_name.clone();
                participant_name_observed_at = row.observed_at_ns;
            }
            let latest_sample = serde_json::from_value::<
                HealthInspectResponseInstancesItemLatestSample,
            >(row.latest_sample_json.clone())?;
            instances.push(HealthInspectResponseInstancesItem {
                instance_id: row.instance_id.clone(),
                deployment_id: row.deployment_id.clone(),
                contract_digest: row.contract_digest.clone(),
                reported_status: wire(row.reported_status.clone())?,
                effective_status: wire(effective_status)?,
                observed_at: rfc3339(row.observed_at_ns)?,
                heartbeat_deadline: rfc3339(row.heartbeat_deadline_ns)?,
                age_ms: Uint64(
                    (now_ns.saturating_sub(row.observed_at_ns) / 1_000_000)
                        .try_into()
                        .unwrap_or_default(),
                ),
                started_at: row.started_at.clone(),
                latest_sample,
                extra: Default::default(),
            });
        }
        let effective_status = if online_instances == 0 {
            "offline"
        } else if has_unhealthy {
            "unhealthy"
        } else if has_degraded || offline_instances > 0 {
            "degraded"
        } else {
            "healthy"
        };

        let history_since_ns = request
            .history_since
            .as_deref()
            .map(parse_rfc3339_ns)
            .transpose()?
            .unwrap_or(i64::MIN);
        let history_limit = request
            .history_limit
            .map(|value| value.0 .0)
            .unwrap_or(100)
            .clamp(1, 500);
        let instance_filter = request.instance_id.as_ref().map(AsRef::<str>::as_ref);
        let history_rows = sqlx::query!(
            r#"
            SELECT
                interval_id,
                instance_id,
                started_at_ns,
                ended_at_ns,
                reported_status,
                effective_status,
                checks_json,
                reason
            FROM trellis_health.health_status_intervals
            WHERE tenant_id = $1
              AND participant_kind = $2
              AND contract_id = $3
              AND ($4::TEXT IS NULL OR instance_id = $4)
              AND COALESCE(ended_at_ns, $5) >= $6
            ORDER BY started_at_ns DESC, interval_id DESC
            LIMIT $7
            "#,
            &self.tenant_id,
            request.participant_kind.as_str(),
            request.contract_id.as_ref(),
            instance_filter,
            now_ns,
            history_since_ns,
            history_limit,
        )
        .fetch_all(&mut *tx)
        .await?;

        let mut history = Vec::with_capacity(history_rows.len());
        for row in history_rows {
            let checks =
                serde_json::from_value::<Vec<HealthHeartbeatSampleChecksItem>>(row.checks_json)?;
            history.push(HealthInspectResponseHistoryItem {
                interval_id: wire(row.interval_id.to_string())?,
                instance_id: row.instance_id,
                started_at: rfc3339(row.started_at_ns)?,
                ended_at: row.ended_at_ns.map(rfc3339).transpose()?,
                reported_status: wire(row.reported_status)?,
                effective_status: wire(row.effective_status)?,
                checks: checks
                    .into_iter()
                    .map(|check| {
                        Ok(HealthInspectResponseHistoryItemChecksItem {
                            name: check.name.to_string(),
                            status: wire(check.status.as_str())?,
                            extra: Default::default(),
                        })
                    })
                    .collect::<Result<Vec<_>, HealthStoreError>>()?,
                reason: wire(row.reason)?,
                extra: Default::default(),
            });
        }

        let projection = projection_meta(&mut *tx, &self.tenant_id).await?;
        tx.commit().await?;
        Ok(Some(HealthInspectResponse {
            participant: HealthInspectResponseParticipant {
                participant_kind: wire(&request.participant_kind)?,
                contract_id: request.contract_id.to_string(),
                participant_name,
                effective_status: wire(effective_status)?,
                online_instances: Uint64(online_instances),
                offline_instances: Uint64(offline_instances),
                extra: Default::default(),
            },
            instances,
            history,
            as_of: rfc3339(now_ns)?,
            projection: HealthInspectResponseProjection {
                last_stream_sequence: Uint64(
                    projection
                        .last_stream_sequence
                        .try_into()
                        .unwrap_or_default(),
                ),
                revision: Uint64(projection.revision.try_into().unwrap_or_default()),
                gap_detected: projection.gap_detected,
                retained_from: projection.retained_from,
                complete_since: projection.complete_since,
                extra: Default::default(),
            },
            extra: Default::default(),
        }))
    }

    pub(crate) async fn metrics(
        &self,
        request: &HealthMetricsRequest,
        now_ns: i64,
    ) -> Result<HealthMetricsResponse, HealthStoreError> {
        let start_ns = parse_rfc3339_ns(&request.start)?;
        let end_ns = parse_rfc3339_ns(&request.end)?;
        let step_ns = request
            .step_ms
            .0
             .0
            .checked_mul(1_000_000)
            .ok_or(HealthStoreError::TimestampRange)?;
        if start_ns >= end_ns || step_ns < 300_000_000_000 {
            return Err(HealthStoreError::TimestampRange);
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let selected = request
            .instance_ids
            .as_ref()
            .filter(|ids| !ids.is_empty())
            .map(|ids| {
                ids.iter()
                    .map(|id| id.as_ref().to_owned())
                    .collect::<Vec<String>>()
            });
        let instance_ids = sqlx::query_scalar!(
            "SELECT DISTINCT instance_id FROM trellis_health.health_latest
             WHERE tenant_id=$1 AND participant_kind=$2 AND contract_id=$3
               AND ($4::text[] IS NULL OR instance_id = ANY($4))",
            &self.tenant_id,
            request.participant_kind.as_str(),
            request.contract_id.as_ref(),
            selected.as_deref()
        )
        .fetch_all(&mut *tx)
        .await?;

        let bucket_count = usize::try_from((end_ns - start_ns + step_ns - 1) / step_ns)
            .map_err(|_| HealthStoreError::TimestampRange)?;
        if bucket_count.saturating_mul(instance_ids.len()) > 1_000 {
            return Err(HealthStoreError::TimestampRange);
        }

        let mut summary_observed_ms = 0_i64;
        let mut summary_online_ms = 0_i64;
        let mut summary_samples = 0_i64;
        let mut summary_transitions = 0_i64;
        let mut series = Vec::with_capacity(instance_ids.len());
        let mut by_instance = BTreeMap::new();
        for instance_id in &instance_ids {
            let buckets = (0..bucket_count)
                .map(|index| {
                    let bucket_start =
                        start_ns + step_ns * i64::try_from(index).unwrap_or(i64::MAX);
                    MetricBucket::new(bucket_start, (bucket_start + step_ns).min(end_ns))
                })
                .collect::<Vec<_>>();

            by_instance.insert(instance_id.clone(), buckets);
        }
        let intervals = sqlx::query!(
            r#"
                SELECT instance_id,
                    started_at_ns,
                    COALESCE(ended_at_ns, $5) AS "ended_at_ns!",
                    effective_status
                FROM trellis_health.health_status_intervals
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = ANY($4)
                  AND started_at_ns < $5
                  AND COALESCE(ended_at_ns, $5) > $6
                "#,
            &self.tenant_id,
            request.participant_kind.as_str(),
            request.contract_id.as_ref(),
            &instance_ids,
            end_ns,
            start_ns,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut seen = BTreeSet::new();
        for interval in intervals {
            if !seen.insert(interval.instance_id.clone()) {
                summary_transitions += 1;
            }
            let Some(buckets) = by_instance.get_mut(&interval.instance_id) else {
                continue;
            };
            for bucket in buckets {
                let overlap_ns = interval.ended_at_ns.min(bucket.end_ns)
                    - interval.started_at_ns.max(bucket.start_ns);
                if overlap_ns > 0 {
                    bucket.add_status(&interval.effective_status, overlap_ns / 1_000_000);
                }
            }
        }

        let metric_start = start_ns - start_ns.rem_euclid(300_000_000_000);
        let sample_rows = sqlx::query!(
            r#"
                SELECT instance_id, bucket_start_ns, sample_count
                FROM trellis_health.health_metric_buckets
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = ANY($4)
                  AND bucket_start_ns >= $5
                  AND bucket_start_ns < $6
                "#,
            &self.tenant_id,
            request.participant_kind.as_str(),
            request.contract_id.as_ref(),
            &instance_ids,
            metric_start,
            end_ns,
        )
        .fetch_all(&mut *tx)
        .await?;
        for row in sample_rows {
            if let Some(bucket) = by_instance
                .get_mut(&row.instance_id)
                .and_then(|buckets| metric_bucket_mut(buckets, row.bucket_start_ns))
            {
                bucket.sample_count += row.sample_count;
                summary_samples += row.sample_count;
            }
        }

        let check_rows = sqlx::query!(
            r#"
                SELECT instance_id,
                    bucket_start_ns,
                    check_name,
                    sample_count,
                    ok_count,
                    degraded_count,
                    failed_count,
                    latency_sum_ms,
                    latency_max_ms
                FROM trellis_health.health_check_metric_buckets
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = ANY($4)
                  AND bucket_start_ns >= $5
                  AND bucket_start_ns < $6
                "#,
            &self.tenant_id,
            request.participant_kind.as_str(),
            request.contract_id.as_ref(),
            &instance_ids,
            metric_start,
            end_ns,
        )
        .fetch_all(&mut *tx)
        .await?;
        for row in check_rows {
            if !matches_filter(request.check_names.as_ref(), &row.check_name) {
                continue;
            }
            if let Some(bucket) = by_instance
                .get_mut(&row.instance_id)
                .and_then(|buckets| metric_bucket_mut(buckets, row.bucket_start_ns))
            {
                let check = bucket.checks.entry(row.check_name).or_default();
                check.sample_count += row.sample_count;
                check.ok_count += row.ok_count;
                check.degraded_count += row.degraded_count;
                check.failed_count += row.failed_count;
                check.latency_sum_ms += row.latency_sum_ms;
                check.latency_max_ms = check.latency_max_ms.max(row.latency_max_ms);
            }
        }

        for (instance_id, buckets) in by_instance {
            let response_buckets = buckets
                .into_iter()
                .map(|bucket| {
                    summary_observed_ms += bucket.observed_ms;
                    summary_online_ms +=
                        bucket.healthy_ms + bucket.degraded_ms + bucket.unhealthy_ms;
                    Ok(HealthMetricsResponseSeriesItemBucketsItem {
                        start: rfc3339(bucket.start_ns)?,
                        end: rfc3339(bucket.end_ns)?,
                        observed_ms: Uint64(bucket.observed_ms.try_into().unwrap_or_default()),
                        sample_count: Uint64(bucket.sample_count.try_into().unwrap_or_default()),
                        healthy_ms: Uint64(bucket.healthy_ms.try_into().unwrap_or_default()),
                        degraded_ms: Uint64(bucket.degraded_ms.try_into().unwrap_or_default()),
                        unhealthy_ms: Uint64(bucket.unhealthy_ms.try_into().unwrap_or_default()),
                        offline_ms: Uint64(bucket.offline_ms.try_into().unwrap_or_default()),
                        checks: bucket
                            .checks
                            .into_iter()
                            .map(|(name, check)| {
                                HealthMetricsResponseSeriesItemBucketsItemChecksItem {
                                    name,
                                    sample_count: Uint64(
                                        check.sample_count.try_into().unwrap_or_default(),
                                    ),
                                    ok_count: Uint64(check.ok_count.try_into().unwrap_or_default()),
                                    degraded_count: Uint64(
                                        check.degraded_count.try_into().unwrap_or_default(),
                                    ),
                                    failed_count: Uint64(
                                        check.failed_count.try_into().unwrap_or_default(),
                                    ),
                                    latency_average_ms: if check.sample_count == 0 {
                                        Number(0.0).into()
                                    } else {
                                        Number(check.latency_sum_ms / check.sample_count as f64)
                                            .into()
                                    },
                                    latency_max_ms: Number(check.latency_max_ms).into(),
                                    extra: Default::default(),
                                }
                            })
                            .collect(),
                        extra: Default::default(),
                    })
                })
                .collect::<Result<Vec<_>, HealthStoreError>>()?;
            series.push(HealthMetricsResponseSeriesItem {
                participant_kind: wire(&request.participant_kind)?,
                contract_id: request.contract_id.to_string(),
                instance_id,
                buckets: response_buckets,
                extra: Default::default(),
            });
        }

        let projection = projection_meta(&mut *tx, &self.tenant_id).await?;
        tx.commit().await?;
        Ok(HealthMetricsResponse {
            series,
            summary: HealthMetricsResponseSummary {
                availability: (summary_observed_ms > 0)
                    .then(|| Number(summary_online_ms as f64 / summary_observed_ms as f64).into()),
                observed_ms: Uint64(summary_observed_ms.try_into().unwrap_or_default()),
                online_ms: Uint64(summary_online_ms.try_into().unwrap_or_default()),
                sample_count: Uint64(summary_samples.try_into().unwrap_or_default()),
                transitions: Uint64(summary_transitions.try_into().unwrap_or_default()),
                extra: Default::default(),
            },
            as_of: rfc3339(now_ns)?,
            projection: HealthMetricsResponseProjection {
                last_stream_sequence: Uint64(
                    projection
                        .last_stream_sequence
                        .try_into()
                        .unwrap_or_default(),
                ),
                revision: Uint64(projection.revision.try_into().unwrap_or_default()),
                gap_detected: projection.gap_detected,
                retained_from: projection.retained_from,
                complete_since: projection.complete_since,
                extra: Default::default(),
            },
            extra: Default::default(),
        })
    }
}

#[derive(Debug)]
struct MetricBucket {
    start_ns: i64,
    end_ns: i64,
    observed_ms: i64,
    sample_count: i64,
    healthy_ms: i64,
    degraded_ms: i64,
    unhealthy_ms: i64,
    offline_ms: i64,
    checks: BTreeMap<String, CheckMetric>,
}

impl MetricBucket {
    fn new(start_ns: i64, end_ns: i64) -> Self {
        Self {
            start_ns,
            end_ns,
            observed_ms: 0,
            sample_count: 0,
            healthy_ms: 0,
            degraded_ms: 0,
            unhealthy_ms: 0,
            offline_ms: 0,
            checks: BTreeMap::new(),
        }
    }

    fn add_status(&mut self, status: &str, duration_ms: i64) {
        self.observed_ms += duration_ms;
        match status {
            "healthy" => self.healthy_ms += duration_ms,
            "degraded" => self.degraded_ms += duration_ms,
            "unhealthy" => self.unhealthy_ms += duration_ms,
            "offline" => self.offline_ms += duration_ms,
            _ => {}
        }
    }
}

#[derive(Debug, Default)]
struct CheckMetric {
    sample_count: i64,
    ok_count: i64,
    degraded_count: i64,
    failed_count: i64,
    latency_sum_ms: f64,
    latency_max_ms: f64,
}

fn metric_bucket_mut(buckets: &mut [MetricBucket], timestamp_ns: i64) -> Option<&mut MetricBucket> {
    buckets
        .iter_mut()
        .find(|bucket| timestamp_ns >= bucket.start_ns && timestamp_ns < bucket.end_ns)
}

fn matches_filter<T: AsRef<str>>(filter: Option<&Vec<T>>, value: &str) -> bool {
    filter.is_none_or(|filter| {
        filter.is_empty() || filter.iter().any(|candidate| candidate.as_ref() == value)
    })
}

fn query_digest(request: &HealthQueryRequest) -> Result<String, HealthStoreError> {
    let value = serde_json::json!({
        "endpoint": "health.Query",
        "participantKinds": request.participant_kinds,
        "contractIds": request.contract_ids,
        "deploymentIds": request.deployment_ids,
        "statuses": request.statuses,
        "search": request.search,
        "order": ["participantKind", "participantId"],
    });
    pagination_query_digest("health.Query", &value).map_err(|_| HealthStoreError::InvalidPagination)
}

fn decode_cursor(cursor: &str, query_digest: &str) -> Result<(String, String), HealthStoreError> {
    let after: (String, String) = decode_pagination_cursor(cursor, query_digest)
        .map_err(|_| HealthStoreError::InvalidPagination)?;
    if after.0.is_empty() || after.1.is_empty() {
        return Err(HealthStoreError::InvalidPagination);
    }
    Ok(after)
}

fn encode_cursor(
    query_digest: &str,
    entry: &HealthQueryResponseEntriesItem,
) -> Result<String, HealthStoreError> {
    encode_pagination_cursor(
        query_digest,
        &(
            entry.participant_kind.as_str().to_owned(),
            entry.contract_id.clone(),
        ),
    )
    .map_err(|_| HealthStoreError::InvalidPagination)
}

fn wire<T: DeserializeOwned, S: Serialize>(value: S) -> Result<T, HealthStoreError> {
    Ok(serde_json::from_value(serde_json::to_value(value)?)?)
}

async fn load_latest<'e, E: PgExecutor<'e>>(
    executor: E,
    tenant_id: &str,
    inspect: Option<&HealthInspectRequest>,
) -> Result<Vec<LatestRow>, sqlx::Error> {
    sqlx::query_as!(
        LatestRow,
        r#"
        SELECT
            participant_kind,
            contract_id,
            instance_id,
            deployment_id,
            participant_name,
            contract_digest,
            reported_status,
            effective_status,
            observed_at_ns,
            heartbeat_deadline_ns,
            started_at,
            runtime,
            version,
            CASE WHEN $2::text IS NULL THEN 'null'::jsonb ELSE latest_sample_json END AS "latest_sample_json!"
        FROM trellis_health.health_latest
        WHERE tenant_id = $1 AND ($2::text IS NULL OR participant_kind = $2 AND contract_id = $3)
          AND ($4::text IS NULL OR instance_id = $4)
        ORDER BY participant_kind, contract_id, instance_id
        "#,
        tenant_id,
        inspect.map(|r| r.participant_kind.as_str()),
        inspect.map(|r| r.contract_id.as_ref()),
        inspect.and_then(|r| r.instance_id.as_ref().map(|id| id.as_ref())),
    )
    .fetch_all(executor)
    .await
}

#[derive(Debug)]
struct ProjectionMeta {
    last_stream_sequence: i64,
    revision: i64,
    gap_detected: bool,
    retained_from: Option<String>,
    complete_since: Option<String>,
}

async fn projection_meta<'e, E: PgExecutor<'e>>(
    executor: E,
    tenant_id: &str,
) -> Result<ProjectionMeta, HealthStoreError> {
    let row = sqlx::query!(
        r#"
        SELECT
            last_stream_sequence,
            revision,
            gap_detected,
            retained_from_ns,
            complete_since_ns
        FROM trellis_health.health_projection_meta
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_one(executor)
    .await?;
    Ok(ProjectionMeta {
        last_stream_sequence: row.last_stream_sequence,
        revision: row.revision,
        gap_detected: row.gap_detected,
        retained_from: row.retained_from_ns.map(rfc3339).transpose()?,
        complete_since: row.complete_since_ns.map(rfc3339).transpose()?,
    })
}

fn parse_rfc3339_ns(value: &str) -> Result<i64, HealthStoreError> {
    let timestamp =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
            .map_err(|_| HealthStoreError::TimestampRange)?
            .unix_timestamp_nanos();
    i64::try_from(timestamp).map_err(|_| HealthStoreError::TimestampRange)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::store::HeartbeatIdentity;
    use trellis_runtime_apis::__types::trellis::HealthHeartbeatSample;

    #[tokio::test]
    async fn inspect_reads_consistent_snapshot_under_concurrent_transitions() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        crate::storage::migrate_health(pg.pool()).await.unwrap();
        let store = HealthStore::new(pg.pool().clone(), "default");
        store.ensure_initialized().await.unwrap();

        let base_ns = 1_767_225_600_000_000_000_i64;
        let identity = HeartbeatIdentity {
            session_key: "sess-snapshot".into(),
            participant_kind: "service".into(),
            contract_id: "example.snapshot@v1".into(),
            contract_digest: "digest-snapshot".into(),
            deployment_id: "dep-snapshot".into(),
            instance_id: "inst-snapshot".into(),
        };
        let make_sample = |seq: u64, status: &str| -> HealthHeartbeatSample {
            serde_json::from_value(serde_json::json!({
                "sample": { "id": format!("HB{seq:026}"), "time": "2026-01-01T00:00:00Z" },
                "participant": {
                    "contractDigest": "digest-snapshot",
                    "contractId": "example.snapshot@v1",
                    "info": {},
                    "instanceId": "inst-snapshot",
                    "kind": "service",
                    "name": "Snapshot Worker",
                    "publishIntervalMs": "30000",
                    "runtime": "rust",
                    "startedAt": "2026-01-01T00:00:00Z"
                },
                "reportedStatus": status,
                "checks": [{ "latencyMs": 1.0, "name": "nats", "status": if status == "healthy" { "ok" } else { "degraded" } }]
            }))
            .unwrap()
        };

        // Initial healthy sample -> revision 1, 1 interval.
        store
            .project_sample(&identity, &make_sample(1, "healthy"), base_ns, base_ns, 1)
            .await
            .unwrap();

        let writer_store = store.clone();
        let writer_identity = identity.clone();
        let writer = tokio::spawn(async move {
            for seq in 2..=40_u64 {
                let status = if seq % 2 == 0 { "degraded" } else { "healthy" };
                let observed = base_ns + i64::try_from(seq).unwrap() * 1_000_000;
                writer_store
                    .project_sample(
                        &writer_identity,
                        &make_sample(seq, status),
                        observed,
                        observed,
                        seq,
                    )
                    .await
                    .unwrap();
            }
        });

        let req = HealthInspectRequest {
            tenant_id: None,
            contract_id: "example.snapshot@v1".to_string().into(),
            history_limit: None,
            history_since: None,
            instance_id: None,
            participant_kind: wire("service").unwrap(),
            extra: Default::default(),
        };
        for _ in 0..50 {
            let resp = store
                .inspect(&req, base_ns + 1_000_000_000)
                .await
                .unwrap()
                .expect("participant exists");
            assert_eq!(resp.instances.len(), 1);
            let latest_status = serde_json::to_value(&resp.instances[0].effective_status).unwrap();
            let newest_interval_status =
                serde_json::to_value(&resp.history[0].effective_status).unwrap();
            assert_eq!(
                latest_status, newest_interval_status,
                "latest instance status and newest status interval must come from one snapshot"
            );
            assert_eq!(
                resp.history.len() as u64,
                resp.projection.revision.0,
                "history interval count must match projection revision from the same snapshot"
            );
        }

        writer.await.unwrap();
    }
}
