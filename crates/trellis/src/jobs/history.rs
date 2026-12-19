use crate::telemetry::propagation::TraceCarrier;
use opentelemetry::{context::FutureExt as _, trace::TraceContextExt as _, Context};
use std::fmt;

use crate::client::TrellisClient;
use crate::jobs::types::JobEvent;

/// Failure reading or decoding historical job events from the Jobs service.
#[derive(Debug, Clone)]
pub(crate) enum HistoryReadError {
    /// Transport, request, or sequencing failure while querying job history.
    Read(String),
    /// A persisted lifecycle entry could not be decoded as a `JobEvent`.
    Decode { sequence: u64, details: String },
}

impl fmt::Display for HistoryReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(details) => formatter.write_str(details),
            Self::Decode { sequence, details } => write!(
                formatter,
                "invalid job lifecycle payload at sequence {sequence}: {details}"
            ),
        }
    }
}

/// Read one resource-owned job at a fixed broker watermark through the Jobs provider.
pub(crate) async fn read(
    client: &TrellisClient,
    queue: &str,
    job_id: &str,
    producer: Option<&crate::jobs::types::JobContext>,
) -> Result<Vec<(u64, JobEvent)>, HistoryReadError> {
    // Workers read history before an attempt exists. A wait in caller code
    // keeps its active span, falling back to the job's creation context.
    let current = Context::current();
    let parent = if current.span().span_context().is_valid() {
        current
    } else {
        producer
            .and_then(|job| TraceCarrier::new(job.traceparent.clone(), job.tracestate.clone()))
            .map_or(current, |carrier| carrier.context())
    };
    let mut next = 1_u64;
    let mut through = None;
    let mut events = Vec::new();
    loop {
        let input = crate::__types::trellis::JobsHistoryRequest {
            queue: queue.into(),
            job_id: job_id.into(),
            from_sequence: next.into(),
            through_sequence: through.map(Into::into),
            extra: Default::default(),
        };
        let value = client
            .request_json_value(
                "trellis.jobs@v1",
                trellis_protocol::CatalogActionIdentity {
                    kind: trellis_protocol::ApiSurfaceKind::Rpc,
                    name: "History".into(),
                    direction: trellis_protocol::PermissionAction::Call,
                },
                &trellis_protocol::derive_rpc_subject("trellis.jobs@v1", "History")
                    .map_err(|error| HistoryReadError::Read(error.to_string()))?,
                &serde_json::to_value(input)
                    .map_err(|error| HistoryReadError::Read(error.to_string()))?,
            )
            .with_context(parent.clone())
            .await
            .map_err(|error| HistoryReadError::Read(error.to_string()))?;
        let page: crate::__types::trellis::JobsHistoryResponse = serde_json::from_value(value)
            .map_err(|error| HistoryReadError::Read(error.to_string()))?;
        if through.is_some_and(|through| through != page.through_sequence.0) {
            return Err(HistoryReadError::Read(
                "Jobs history watermark changed".into(),
            ));
        }
        through = Some(page.through_sequence.0);
        for entry in page.entries {
            if entry.sequence.0 < next || entry.sequence.0 > page.through_sequence.0 {
                return Err(HistoryReadError::Read(
                    "Jobs history sequence out of range".into(),
                ));
            }
            next =
                entry.sequence.0.checked_add(1).ok_or_else(|| {
                    HistoryReadError::Read("Jobs history sequence overflow".into())
                })?;
            let event = serde_json::from_slice(&entry.payload.0).map_err(|error| {
                HistoryReadError::Decode {
                    sequence: entry.sequence.0,
                    details: error.to_string(),
                }
            })?;
            events.push((entry.sequence.0, event));
        }
        match page.next_sequence {
            Some(cursor) if cursor.0 >= next && cursor.0 <= page.through_sequence.0 => {
                next = cursor.0
            }
            Some(_) => {
                return Err(HistoryReadError::Read(
                    "Jobs history cursor out of range".into(),
                ))
            }
            None => return Ok(events),
        }
    }
}
