//! Rust caller leg for the `liveprobe@v1` acceptance scenario.
//!
//! Drives one busy Feed (1,025 ordered frames, then a sentinel 1,026) and one
//! quiet Feed (idle across heartbeat cycles, then one released frame) on a
//! single caller connection, and prints a bounded JSON summary the case
//! harness asserts against. With the `stall` argument it instead holds one
//! active Feed until the harness has stopped and resumed this process, then
//! counts the frames of a 300-frame release.

use futures_util::StreamExt;
use runtime_trellis::apis::runtime_trellis_liveprobe_v1::{lives, rpc};
use runtime_trellis::apps::runtime_trellis_live_probe_caller::{Client, Request};
use runtime_trellis::types::LiveProbeFrame;
use runtime_trellis::Int64;
use std::io::Write as _;
use std::time::Duration;

const BUSY_TOTAL: i64 = 1_026;
const TWO_HEARTBEATS: Duration = Duration::from_millis(21_000);

async fn next_frame<S>(
    stream: &mut S,
    expected: i64,
    label: &str,
) -> Result<LiveProbeFrame, Box<dyn std::error::Error>>
where
    S: futures_util::Stream<Item = Result<LiveProbeFrame, trellis_rs::client::TrellisClientError>>
        + Unpin,
{
    let frame = stream
        .next()
        .await
        .ok_or_else(|| format!("{label} ended before frame {expected}"))??;
    if frame.index.0 != expected {
        return Err(format!(
            "{label} frame {} out of order (expected {expected})",
            frame.index.0
        )
        .into());
    }
    Ok(frame)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::from_generated(
        trellis_rs::generated::Client::connect_user(
            trellis_runtime_acceptance::user_options::<Request>(5_000).await?,
        )
        .await?,
    );
    let api = client.runtime_trellis_liveprobe_v1();
    let run_id = format!("v3-{}", std::process::id());
    if std::env::args().nth(1).as_deref() == Some("stall") {
        // One active Feed whose caller the harness stops past a heartbeat and
        // its re-sends, then 300 frames that need consumption credit well
        // beyond the provider's initial 64-frame window.
        let mut stream = api
            .watch(&lives::WatchInput {
                run_id: run_id.clone(),
                stream_id: "stall".to_owned(),
                extra: Default::default(),
            })
            .await?;
        let frames = tokio::spawn(async move {
            let mut frames = 0_i64;
            while let Some(item) = stream.next().await {
                item?;
                frames += 1;
            }
            Ok::<i64, trellis_rs::client::TrellisClientError>(frames)
        });
        let inspect = rpc::InspectInput {
            run_id: run_id.clone(),
            stream_id: "stall".to_owned(),
            extra: Default::default(),
        };
        while api.inspect(&inspect).await?.active.0 != 1 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        println!("LIVE_PROBE_CALLER_STALL");
        std::io::stdout().flush()?;
        tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new())).await??;
        api.release(&rpc::ReleaseInput {
            run_id: run_id.clone(),
            stream_id: "stall".to_owned(),
            through_index: Int64(300),
            finish: true,
            fail: false,
            payload_bytes: None,
            padding_bytes: None,
            extra: Default::default(),
        })
        .await?;
        let frames = tokio::time::timeout(Duration::from_secs(20), frames)
            .await
            .map_err(|_| "the stalled Feed stopped delivering")???;
        println!("LIVE_PROBE_CALLER_RESULT {{\"stallFrames\":{frames}}}");
        std::io::stdout().flush()?;
        return Ok(());
    }
    let mut busy = api
        .watch(&lives::WatchInput {
            run_id: run_id.clone(),
            stream_id: "busy".to_owned(),
            extra: Default::default(),
        })
        .await?;
    let quiet_stream = api
        .watch(&lives::WatchInput {
            run_id: run_id.clone(),
            stream_id: "quiet".to_owned(),
            extra: Default::default(),
        })
        .await?;
    // Activate the quiet Feed immediately; an unpolled prepared handle expires
    // after the reservation window even though no data is expected yet.
    let quiet_task = tokio::spawn(async move {
        let mut stream = quiet_stream;
        let mut indexes = Vec::new();
        while let Some(item) = stream.next().await {
            indexes.push(item?.index.0);
        }
        Ok::<Vec<i64>, trellis_rs::client::TrellisClientError>(indexes)
    });

    api.release(&rpc::ReleaseInput {
        run_id: run_id.clone(),
        stream_id: "busy".to_owned(),
        through_index: Int64(1_025),
        finish: false,
        fail: false,
        payload_bytes: None,
        padding_bytes: None,
        extra: Default::default(),
    })
    .await?;
    for expected in 1..=1_025 {
        next_frame(&mut busy, expected, "busy").await?;
    }

    // Let the quiet Feed cross two real post-activation heartbeat cycles while
    // it still has nothing to deliver.
    tokio::time::sleep(TWO_HEARTBEATS).await;

    api.release(&rpc::ReleaseInput {
        run_id: run_id.clone(),
        stream_id: "quiet".to_owned(),
        through_index: Int64(1),
        finish: true,
        fail: false,
        payload_bytes: None,
        padding_bytes: None,
        extra: Default::default(),
    })
    .await?;
    let quiet_indexes = quiet_task.await??;
    if quiet_indexes != vec![1] {
        return Err(format!("quiet Feed delivered {quiet_indexes:?}, expected [1]").into());
    }

    api.release(&rpc::ReleaseInput {
        run_id: run_id.clone(),
        stream_id: "busy".to_owned(),
        through_index: Int64(BUSY_TOTAL),
        finish: true,
        fail: false,
        payload_bytes: None,
        padding_bytes: None,
        extra: Default::default(),
    })
    .await?;
    next_frame(&mut busy, BUSY_TOTAL, "busy").await?;
    if busy.next().await.transpose()?.is_some() {
        return Err("busy Feed produced a frame past its released range".into());
    }

    let busy_status = api
        .inspect(&rpc::InspectInput {
            run_id: run_id.clone(),
            stream_id: "busy".to_owned(),
            extra: Default::default(),
        })
        .await?;
    let quiet_status = api
        .inspect(&rpc::InspectInput {
            run_id: run_id.clone(),
            stream_id: "quiet".to_owned(),
            extra: Default::default(),
        })
        .await?;
    println!(
        "LIVE_PROBE_CALLER_RESULT {{\"busyFrames\":{},\"quietFrames\":1,\
        \"busyStarts\":{},\"busyCleanups\":{},\"busyActive\":{},\
        \"busyEmitted\":{},\"quietStarts\":{},\"quietCleanups\":{},\
        \"quietActive\":{},\"quietEmitted\":{}}}",
        BUSY_TOTAL,
        busy_status.starts.0,
        busy_status.cleanups.0,
        busy_status.active.0,
        busy_status.emitted.0,
        quiet_status.starts.0,
        quiet_status.cleanups.0,
        quiet_status.active.0,
        quiet_status.emitted.0,
    );
    std::io::stdout().flush()?;
    Ok(())
}
