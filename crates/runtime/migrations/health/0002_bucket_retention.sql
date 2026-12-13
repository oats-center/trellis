CREATE INDEX health_metric_buckets_expiry_idx
    ON trellis_health.health_metric_buckets(tenant_id, bucket_start_ns);
CREATE INDEX health_check_metric_buckets_expiry_idx
    ON trellis_health.health_check_metric_buckets(tenant_id, bucket_start_ns);

-- Installation-wide oldest record for storage telemetry.
CREATE INDEX health_metric_buckets_oldest_idx ON trellis_health.health_metric_buckets (bucket_start_ns);
