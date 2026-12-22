use std::sync::atomic::Ordering;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use tokio::sync::{mpsc, watch};

use super::super::{OperationTransferProgress, ServerError, StoreObjectInfo, StoreResourceClient};
use super::{
    ingress::{Consumed, FrameReader, Ingress},
    transfer_digests_match, FileTransferInfo, UploadTransferGrantPlan,
};
use crate::data_plane::flow::{FlowLimits, SenderWindow};

/// One frame-aware bounded storage upload. Its backend future is driven by the endpoint.
pub struct UploadTransferSession {
    pub(super) plan: UploadTransferGrantPlan,
    pub(super) received: SenderWindow,
    pub(super) consumed: watch::Receiver<Consumed>,
    sender: Option<mpsc::Sender<Ingress>>,
    pub(super) upload_future:
        Option<futures_util::future::BoxFuture<'static, Result<StoreObjectInfo, ServerError>>>,
    pub(super) transferred_bytes: u64,
    pub(super) hasher: Sha256,
    complete: bool,
    updated_at: String,
    /// Bytes go to a handler-owned reader instead of a store write.
    stream: bool,
}

/// Live upload bytes of a `stream` Operation, read by its running handler.
///
/// Reads are backpressured: consumption, not network arrival, earns the
/// caller more credit. End of file is returned only after the caller's final
/// sequence, size and SHA-256 digest were verified and the delivery was
/// durably recorded. Any transfer failure, cancellation or ownership loss
/// surfaces as an I/O error instead of end of file.
pub struct OperationUploadStream {
    inner: FrameReader,
    /// Frames buffered for this reader remain admitted until it is dropped.
    _reservation: std::sync::Arc<crate::data_plane::budget::ReceiveReservation>,
}

impl OperationUploadStream {
    /// Take ownership of the next verified chunk without copying its bytes.
    ///
    /// After a partial read this returns the unread remainder of the frame.
    /// Taking a chunk releases credit for that frame. Process it before
    /// requesting more to keep application buffering bounded.
    /// Returns `None` only after validated completion.
    ///
    /// # Errors
    /// An aborted upload returns an I/O error, including cancellation or
    /// loss of ownership before completion.
    pub async fn next_chunk(&mut self) -> std::io::Result<Option<Bytes>> {
        self.inner.next_chunk().await
    }
}

impl tokio::io::AsyncRead for OperationUploadStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl std::fmt::Debug for OperationUploadStream {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationUploadStream")
            .finish_non_exhaustive()
    }
}

impl UploadTransferSession {
    /// Prepare storage ingress; no backend work begins until authenticated activation.
    pub fn new(plan: UploadTransferGrantPlan, updated_at: impl Into<String>) -> Self {
        let (_, consumed) = watch::channel(Consumed::default());
        let transport = plan.grant.transport.as_nats_stream();
        let received = SenderWindow::new(FlowLimits {
            max_frame_bytes: transport.map_or(0, |transport| transport.max_frame_bytes),
            window_frames: transport.map_or(0, |transport| transport.window_frames),
            window_bytes: transport.map_or(0, |transport| transport.window_bytes),
        });
        Self {
            plan,
            received,
            consumed,
            sender: None,
            upload_future: None,
            transferred_bytes: 0,
            hasher: Sha256::new(),
            complete: false,
            updated_at: updated_at.into(),
            stream: false,
        }
    }

    fn nats_transport(&self) -> Option<&super::NatsStreamTransferTransport> {
        self.plan.grant.transport.as_nats_stream()
    }

    /// Route this session's bytes to the returned handler-owned reader.
    ///
    /// Frames still arrive only after authenticated activation; the reader
    /// simply exists before the handler starts.
    pub(super) fn open_stream(
        &mut self,
        reservation: std::sync::Arc<crate::data_plane::budget::ReceiveReservation>,
    ) -> OperationUploadStream {
        let window_frames = self
            .nats_transport()
            .map_or(0, |transport| transport.window_frames);
        let (sender, receiver) = mpsc::channel(window_frames as usize + 1);
        let (consumed, progress) = watch::channel(Consumed::default());
        self.consumed = progress;
        self.sender = Some(sender);
        self.stream = true;
        OperationUploadStream {
            inner: FrameReader::new(receiver, consumed),
            _reservation: reservation,
        }
    }

    /// Whether bytes stream to a handler instead of a store write.
    pub(super) fn is_stream(&self) -> bool {
        self.stream
    }

    /// Exact one-way DATA subject.
    pub fn subject(&self) -> &str {
        self.nats_transport()
            .map_or("", |transport| transport.data_subject.as_str())
    }

    /// Session public key pinned by the grant.
    pub fn session_key(&self) -> &str {
        &self.plan.grant.consumer.session_key
    }

    pub(super) fn start<C: StoreResourceClient>(&mut self, store: C) -> Result<(), ServerError> {
        let window_frames = self
            .nats_transport()
            .ok_or_else(|| ServerError::Internal("unsupported transfer transport".into()))?
            .window_frames;
        let (sender, receiver) = mpsc::channel(window_frames as usize + 1);
        let (consumed, progress) = watch::channel(Consumed::default());
        let mut reader = FrameReader::new(receiver, consumed);
        let key = self.plan.key.clone();
        self.consumed = progress;
        self.sender = Some(sender);
        self.upload_future = Some(Box::pin(async move {
            store.write_from(&key, &mut reader).await
        }));
        Ok(())
    }

    pub(super) fn consumption(&self) -> Consumed {
        *self.consumed.borrow()
    }

    pub(super) fn progress(&self) -> OperationTransferProgress {
        let consumed = self.consumption();
        OperationTransferProgress {
            chunk_index: consumed.seq.saturating_sub(1),
            chunk_bytes: consumed.frame_bytes,
            transferred_bytes: consumed.bytes,
        }
    }

    pub(super) fn admit(
        &mut self,
        seq: u64,
        bytes: Bytes,
        candidate: Option<Sha256>,
    ) -> Result<(), ServerError> {
        if bytes.is_empty() || self.complete {
            return Err(ServerError::Internal("invalid upload DATA state".into()));
        }
        let max_frame_bytes = self
            .nats_transport()
            .ok_or_else(|| ServerError::Internal("unsupported transfer transport".into()))?
            .max_frame_bytes;
        let consumed = self.consumption();
        let received = self.received.highest_sent.load(Ordering::Acquire);
        self.received
            .apply_credit(received, consumed.seq, Some(consumed.bytes))
            .map_err(|e| ServerError::Internal(format!("upload credit: {e:?}")))?;
        self.received
            .validate_frame_slot(bytes.len() as u64, max_frame_bytes)
            .map_err(|e| ServerError::Internal(format!("upload window violation: {e:?}")))?;
        if seq
            != self
                .received
                .next_frame_seq()
                .map_err(|e| ServerError::Internal(format!("upload sequence: {e:?}")))?
        {
            return Err(ServerError::TransferSequenceOutOfOrder {
                transfer_id: self.plan.grant.transfer_id.clone(),
                expected_seq: received + 1,
                actual_seq: seq,
            });
        }
        let total = self
            .transferred_bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| ServerError::Internal("upload size overflow".into()))?;
        super::enforce_upload_max_bytes(&self.plan, total)?;
        let next = candidate.ok_or_else(|| super::wire::error("missing upload DATA prefix"))?;
        let len = bytes.len() as u64;
        self.sender
            .as_ref()
            .ok_or_else(|| ServerError::Internal("upload ingress not activated".into()))?
            .try_send(Ingress::Frame {
                seq,
                bytes: super::telemetry::Payload::new(
                    bytes,
                    trellis_protocol::transfer::TransferDirection::Send,
                    "provider",
                ),
            })
            .map_err(|e| ServerError::Internal(format!("upload ingress closed/full: {e}")))?;
        self.received
            .commit_frame(seq, len)
            .map_err(|e| ServerError::Internal(format!("upload sequence: {e:?}")))?;
        self.hasher = next;
        self.transferred_bytes = total;
        Ok(())
    }

    /// Verify a stream completion and wait until the handler consumed every
    /// frame. End of file is withheld until [`Self::release_eof`], after the
    /// delivery is durably recorded.
    pub(super) async fn finish_stream(
        &mut self,
        final_seq: u64,
        size: u64,
        digest: &str,
    ) -> Result<FileTransferInfo, ServerError> {
        let actual_digest = self.verify_completion(final_seq, size, digest)?;
        while self.consumption().seq < final_seq {
            self.consumed.changed().await.map_err(|_| {
                ServerError::Internal(
                    "upload stream closed by its handler before completion".into(),
                )
            })?;
        }
        let consumed = self.consumption();
        self.received
            .apply_credit(final_seq, consumed.seq, Some(consumed.bytes))
            .map_err(|e| ServerError::Internal(format!("upload credit: {e:?}")))?;
        self.received.validate_complete(final_seq).map_err(|e| {
            ServerError::Internal(format!("upload incomplete stream consumption: {e:?}"))
        })?;
        self.complete = true;
        Ok(FileTransferInfo {
            key: self.plan.key.clone(),
            size,
            updated_at: time::OffsetDateTime::now_utc()
                .format(&time::format_description::well_known::Rfc3339)
                .map_err(|error| ServerError::Internal(error.to_string()))?,
            digest: actual_digest,
            content_type: self.plan.grant.content_type.clone(),
            metadata: self.plan.grant.metadata.clone(),
        })
    }

    /// Give the handler's stream its end of file once delivery is recorded.
    pub(super) async fn release_eof(&mut self) -> Result<(), ServerError> {
        if let Some(sender) = self.sender.take() {
            // A handler that dropped its reader after consuming every frame
            // needs no end of file; its delivery is already recorded.
            let _ = sender.send(Ingress::Complete).await;
        }
        Ok(())
    }

    fn verify_completion(
        &self,
        final_seq: u64,
        size: u64,
        digest: &str,
    ) -> Result<String, ServerError> {
        let actual_digest = format!(
            "SHA-256={}",
            URL_SAFE_NO_PAD.encode(self.hasher.clone().finalize())
        );
        if final_seq != self.received.highest_sent.load(Ordering::Acquire)
            || size != self.transferred_bytes
            || !transfer_digests_match(digest, &actual_digest)
        {
            tracing::warn!(
                sequence_matches = final_seq == self.received.highest_sent.load(Ordering::Acquire),
                size_matches = size == self.transferred_bytes,
                digest_bytes_match = transfer_digests_match(digest, &actual_digest),
                "upload completion integrity mismatch"
            );
            return Err(ServerError::Internal(
                "upload completion sequence/size/digest mismatch".into(),
            ));
        }
        Ok(actual_digest)
    }

    pub(super) async fn finish(
        &mut self,
        final_seq: u64,
        size: u64,
        digest: &str,
    ) -> Result<FileTransferInfo, ServerError> {
        let actual_digest = self.verify_completion(final_seq, size, digest)?;
        self.sender
            .as_ref()
            .ok_or_else(|| ServerError::Internal("upload ingress not activated".into()))?
            .send(Ingress::Complete)
            .await
            .map_err(|e| ServerError::Internal(e.to_string()))?;
        self.sender.take();
        // Keep the future in self while awaiting; dropping the endpoint cancels it.
        let stored = self
            .upload_future
            .as_mut()
            .ok_or_else(|| ServerError::Internal("upload backend missing".into()))?
            .await;
        self.upload_future.take();
        let stored = stored?;
        if stored.key != self.plan.key
            || stored.size != size
            || !stored
                .digest
                .as_deref()
                .is_some_and(|value| transfer_digests_match(value, &actual_digest))
        {
            return Err(ServerError::Internal(
                "upload backend metadata mismatch".into(),
            ));
        }
        let consumed = self.consumption();
        self.received
            .apply_credit(final_seq, consumed.seq, Some(consumed.bytes))
            .map_err(|e| ServerError::Internal(format!("upload credit: {e:?}")))?;
        self.received.validate_complete(final_seq).map_err(|e| {
            ServerError::Internal(format!("upload incomplete storage consumption: {e:?}"))
        })?;
        self.complete = true;
        Ok(FileTransferInfo {
            key: self.plan.key.clone(),
            size,
            updated_at: match stored.modified_at {
                Some(timestamp) => timestamp
                    .format(&time::format_description::well_known::Rfc3339)
                    .map_err(|error| ServerError::Internal(error.to_string()))?,
                None => self.updated_at.clone(),
            },
            digest: actual_digest,
            content_type: self.plan.grant.content_type.clone(),
            metadata: self.plan.grant.metadata.clone(),
        })
    }

    pub(super) async fn abort(&mut self) {
        self.sender.take();
        self.upload_future.take();
    }

    pub(super) async fn early_backend_failure(&mut self) -> ServerError {
        if self.stream {
            return ServerError::Internal(
                "upload stream closed by its handler before completion".into(),
            );
        }
        let result = match self.upload_future.as_mut() {
            Some(future) => future.await,
            None => return ServerError::Internal("upload backend missing".into()),
        };
        self.upload_future.take();
        match result {
            Err(error) => error,
            Ok(_) => {
                ServerError::Internal("upload backend returned before validated completion".into())
            }
        }
    }

    /// Verify that authenticated completion reached backend commit.
    pub fn ensure_complete(&self) -> Result<(), ServerError> {
        if self.complete {
            Ok(())
        } else {
            Err(ServerError::TransferMissingEof {
                transfer_id: self.plan.grant.transfer_id.clone(),
            })
        }
    }
}

impl std::fmt::Debug for UploadTransferSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("UploadTransferSession")
            .field("plan", &self.plan)
            .field("transferred_bytes", &self.transferred_bytes)
            .field("complete", &self.complete)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_plane::budget::ReceiveBudget;
    use tokio::io::AsyncReadExt;

    fn session(window_bytes: u64) -> UploadTransferSession {
        let grant: super::super::protocol::UploadTransferGrant =
            serde_json::from_value(serde_json::json!({
                "format": "trellis.transfer.v1",
                "type": "UploadTransferGrant",
                "direction": "send",
                "service": "fixture",
                "origin": {
                    "apiId": "fixture.api@v1",
                    "action": { "kind": "operation", "name": "Upload", "direction": "call" }
                },
                "transferId": "transfer",
                "expiresAt": "2099-01-01T00:00:00Z",
                "provider": { "connectionId": "provider", "sessionKey": "provider-key" },
                "consumer": { "connectionId": "consumer", "sessionKey": "consumer-key" },
                "transport": {
                    "kind": "nats-stream",
                    "dataSubject": "data",
                    "controlSubject": "control",
                    "signalSubject": "signal",
                    "maxFrameBytes": window_bytes,
                    "windowFrames": 1,
                    "windowBytes": window_bytes
                },
                "maxBytes": null,
                "contentType": null,
                "metadata": {}
            }))
            .expect("grant fixture");
        UploadTransferSession::new(
            UploadTransferGrantPlan {
                admission: crate::service::RequestContext::default(),
                grant,
                store_alias: String::new(),
                store: String::new(),
                key: "key".into(),
            },
            "2026-01-01T00:00:00Z",
        )
    }

    #[tokio::test]
    async fn frames_the_handler_has_not_read_stay_admitted_after_the_endpoint_ends() {
        static BUDGET: ReceiveBudget = ReceiveBudget::new(1024);
        let reservation = std::sync::Arc::new(BUDGET.reserve(1024).expect("window fits"));
        let mut endpoint = session(1024);
        let mut stream = endpoint.open_stream(std::sync::Arc::clone(&reservation));
        endpoint
            .admit(
                1,
                Bytes::from_static(&[7; 1024]),
                Some(Sha256::new_with_prefix([7; 1024])),
            )
            .expect("frame admitted");
        // The endpoint ends (completion, abort, or expiry) while the frame is
        // still buffered for the handler.
        drop(endpoint);
        drop(reservation);
        assert!(
            BUDGET.reserve(1).is_none(),
            "an unread frame must keep its capacity admitted"
        );
        let mut frame = [0; 1024];
        stream.read_exact(&mut frame).await.expect("buffered frame");
        assert_eq!(frame, [7; 1024]);
        drop(stream);
        assert!(
            BUDGET.reserve(1024).is_some(),
            "capacity returns with the reader"
        );
    }
}
