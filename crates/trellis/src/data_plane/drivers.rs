//! Narrow internal data-plane driver seams for pub/sub, KV, blob storage, and job queues.
//!
//! NATS and JetStream remain the sole implementations in this release; these
//! internal traits isolate transport and storage backend mechanics so future
//! S3/PostgreSQL drivers can be plugged in without breaking public SDK APIs.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;

/// Boxed future alias for internal data-plane driver methods.
#[allow(dead_code)]
pub(crate) type DriverFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

/// Internal pub/sub transport driver seam.
#[allow(dead_code)]
pub(crate) trait PubSubDriver: Send + Sync {
    /// Transport error type.
    type Error: Send + Sync + 'static;

    /// Publish a payload to `subject`.
    fn publish<'a>(&'a self, subject: &'a str, payload: Bytes)
        -> DriverFuture<'a, (), Self::Error>;
}

/// Internal key-value storage driver seam.
#[allow(dead_code)]
pub(crate) trait KvDriver: Send + Sync {
    /// Storage error type.
    type Error: Send + Sync + 'static;

    /// Read the current value and opaque revision token for `key`.
    fn get<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<(Bytes, String)>, Self::Error>;

    /// Put `value` under `key`, returning the new opaque revision token.
    fn put<'a>(&'a self, key: &'a str, value: Bytes) -> DriverFuture<'a, String, Self::Error>;

    /// Delete `key`.
    fn delete<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error>;
}

/// Internal blob/object storage driver seam (ready for future S3-compatible backends).
#[allow(dead_code)]
pub(crate) trait BlobStoreDriver: Send + Sync {
    /// Storage error type.
    type Error: Send + Sync + 'static;

    /// Read an object payload by key.
    fn get_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<Bytes>, Self::Error>;

    /// Store an object payload under `key`.
    fn put_object<'a>(&'a self, key: &'a str, payload: Bytes) -> DriverFuture<'a, (), Self::Error>;

    /// Delete an object by key.
    fn delete_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error>;
}

/// Internal job queue driver seam.
#[allow(dead_code)]
pub(crate) trait JobQueueDriver: Send + Sync {
    /// Queue error type.
    type Error: Send + Sync + 'static;

    /// Publish a serialized job work payload onto `subject`.
    fn enqueue<'a>(&'a self, subject: &'a str, payload: Bytes)
        -> DriverFuture<'a, (), Self::Error>;
}
