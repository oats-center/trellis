//! Narrow internal data-plane driver seams for pub/sub, KV, blob storage, and job queues.
//!
//! NATS and JetStream remain the sole implementations in this release; these
//! internal traits isolate transport and storage backend mechanics so future
//! S3/PostgreSQL drivers can be plugged in without breaking public SDK APIs.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use tokio::io::AsyncReadExt as _;

/// Boxed future alias for internal data-plane driver methods.
pub(crate) type DriverFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

/// Internal pub/sub transport driver seam.
pub(crate) trait PubSubDriver: Send + Sync {
    /// Transport error type.
    type Error: Send + Sync + 'static;

    /// Publish a payload to `subject`.
    #[allow(dead_code)]
    fn publish<'a>(&'a self, subject: &'a str, payload: Bytes)
        -> DriverFuture<'a, (), Self::Error>;
}

/// Internal key-value storage driver seam.
pub(crate) trait KvDriver: Send + Sync {
    /// Storage error type.
    type Error: Send + Sync + 'static;

    /// Read the current value and opaque revision token for `key`.
    #[allow(dead_code)]
    fn get<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<(Bytes, String)>, Self::Error>;

    /// Put `value` under `key`, returning the new opaque revision token.
    #[allow(dead_code)]
    fn put<'a>(&'a self, key: &'a str, value: Bytes) -> DriverFuture<'a, String, Self::Error>;

    /// Delete `key`.
    #[allow(dead_code)]
    fn delete<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error>;
}

/// Internal blob/object storage driver seam (ready for future S3-compatible backends).
pub(crate) trait BlobStoreDriver: Send + Sync {
    /// Storage error type.
    type Error: Send + Sync + 'static;

    /// Read an object payload by key.
    #[allow(dead_code)]
    fn get_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<Bytes>, Self::Error>;

    /// Store an object payload under `key`.
    #[allow(dead_code)]
    fn put_object<'a>(&'a self, key: &'a str, payload: Bytes) -> DriverFuture<'a, (), Self::Error>;

    /// Delete an object by key.
    #[allow(dead_code)]
    fn delete_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error>;
}

/// Internal job queue driver seam.
pub(crate) trait JobQueueDriver: Send + Sync {
    /// Queue error type.
    type Error: Send + Sync + 'static;

    /// Publish a serialized job work payload onto `subject`.
    #[allow(dead_code)]
    fn enqueue<'a>(&'a self, subject: &'a str, payload: Bytes)
        -> DriverFuture<'a, (), Self::Error>;
}

impl PubSubDriver for async_nats::Client {
    type Error = String;

    fn publish<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
    ) -> DriverFuture<'a, (), Self::Error> {
        let subject = subject.to_owned();
        Box::pin(async move {
            async_nats::Client::publish(self, subject, payload)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

impl KvDriver for async_nats::jetstream::kv::Store {
    type Error = String;

    fn get<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<(Bytes, String)>, Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            let entry = async_nats::jetstream::kv::Store::entry(self, key)
                .await
                .map_err(|error| error.to_string())?;
            Ok(entry.and_then(|item| {
                if matches!(
                    item.operation,
                    async_nats::jetstream::kv::Operation::Delete
                        | async_nats::jetstream::kv::Operation::Purge
                ) {
                    None
                } else {
                    Some((item.value, item.revision.to_string()))
                }
            }))
        })
    }

    fn put<'a>(&'a self, key: &'a str, value: Bytes) -> DriverFuture<'a, String, Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            let rev = async_nats::jetstream::kv::Store::put(self, key, value)
                .await
                .map_err(|error| error.to_string())?;
            Ok(rev.to_string())
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            async_nats::jetstream::kv::Store::delete(self, key)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

impl BlobStoreDriver for async_nats::jetstream::object_store::ObjectStore {
    type Error = String;

    fn get_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, Option<Bytes>, Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            match async_nats::jetstream::object_store::ObjectStore::get(self, key).await {
                Ok(mut object) => {
                    let mut buf = Vec::new();
                    object
                        .read_to_end(&mut buf)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(Some(Bytes::from(buf)))
                }
                Err(error)
                    if error.kind()
                        == async_nats::jetstream::object_store::GetErrorKind::NotFound =>
                {
                    Ok(None)
                }
                Err(error) => Err(error.to_string()),
            }
        })
    }

    fn put_object<'a>(&'a self, key: &'a str, payload: Bytes) -> DriverFuture<'a, (), Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            let mut cursor = std::io::Cursor::new(payload);
            async_nats::jetstream::object_store::ObjectStore::put(self, key.as_str(), &mut cursor)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> DriverFuture<'a, (), Self::Error> {
        let key = key.to_owned();
        Box::pin(async move {
            async_nats::jetstream::object_store::ObjectStore::delete(self, key)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

impl JobQueueDriver for async_nats::jetstream::Context {
    type Error = String;

    fn enqueue<'a>(
        &'a self,
        subject: &'a str,
        payload: Bytes,
    ) -> DriverFuture<'a, (), Self::Error> {
        let subject = subject.to_owned();
        Box::pin(async move {
            let ack = async_nats::jetstream::Context::publish(self, subject, payload)
                .await
                .map_err(|error| error.to_string())?;
            ack.await.map(|_| ()).map_err(|error| error.to_string())
        })
    }
}
