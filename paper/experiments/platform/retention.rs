//! Drive production Event pruning at a recorded cohort boundary in the
//! disposable database owned by event-retention.mjs.
use std::time::Instant;

use anyhow::{ensure, Context};
use sqlx::postgres::PgPoolOptions;
use time::OffsetDateTime;
use trellis_events_runtime::{retention::RETENTION_BATCH, EventsStore};

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let port: u16 = args.next().context("missing local testkit port")?.parse()?;
    let day: i32 = args.next().context("missing simulated day")?.parse()?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("postgres://trellis@127.0.0.1:{port}/trellis"))
        .await?;
    let (tenant, last_ns, first_kept_ns): (String, i64, i64) = sqlx::query_as(
        "SELECT old.tenant_id, old.last_ns, kept.first_ns
         FROM retention_cohorts old JOIN retention_cohorts kept USING (tenant_id)
         WHERE old.day = $1 - 90 AND kept.day = $1 - 89",
    )
    .bind(day)
    .fetch_one(&pool)
    .await?;
    ensure!(last_ns < first_kept_ns, "overlapping recording times");
    let cutoff = OffsetDateTime::from_unix_timestamp_nanos(first_kept_ns.into())?;
    let store = EventsStore::new(pool, tenant);
    let start = Instant::now();
    let mut total = 0;
    loop {
        let removed = store.prune_history(cutoff, RETENTION_BATCH).await?;
        total += removed;
        if removed < RETENTION_BATCH {
            break;
        }
    }
    println!(
        "{}",
        serde_json::json!({"removed": total, "ms": start.elapsed().as_secs_f64()*1000.0})
    );
    Ok(())
}
