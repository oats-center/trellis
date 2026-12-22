//! Application-level coalescing for fallible streams.

use futures_util::{stream, Stream, StreamExt};
use std::{
    collections::HashMap,
    hash::Hash,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::task::AbortOnDropHandle;

/// Keep the newest pending value for each application-selected key.
///
/// Use this on a provider source before returning an **ordered** Live stream,
/// or on the reader side before expensive application work. Replacements
/// keep their original turn. No other key is evicted. At capacity, a new
/// key waits for space and pauses the source. Budget for `max_keys` values
/// plus one waiting input, separately from the Live wire limits.
///
/// Starts a Tokio task immediately. Dropping the output aborts the task.
/// Pending values drain before EOF or the first source error. When applied
/// to a subscription, pulling a value into this adapter releases Live credit.
///
/// # Panics
///
/// Requires a running Tokio runtime. A source or selector panic propagates
/// when the output is drained.
pub fn latest_by<S, T, E, K, F>(
    source: S,
    max_keys: NonZeroUsize,
    mut key_of: F,
) -> impl Stream<Item = Result<T, E>> + Send
where
    S: Stream<Item = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    K: Clone + Eq + Hash + Send + 'static,
    F: FnMut(&T) -> K + Send + 'static,
{
    // Only the first occurrence queues a key. The producer can replace its
    // value even when every slot is occupied. Never hold a lock across await.
    let pending = Arc::new(Mutex::new(HashMap::<K, T>::new()));
    let queue = Arc::clone(&pending);
    let (tx, rx) = mpsc::channel(max_keys.get().min(tokio::sync::Semaphore::MAX_PERMITS));
    let task = AbortOnDropHandle::new(tokio::spawn(async move {
        tokio::pin!(source);
        while let Some(item) = source.next().await {
            let value = item?;
            let key = key_of(&value);
            tokio::task::consume_budget().await;
            if let Some(slot) = queue.lock().expect("pending snapshots").get_mut(&key) {
                *slot = value;
                continue;
            }
            let Ok(permit) = tx.reserve().await else {
                break;
            };
            queue
                .lock()
                .expect("pending snapshots")
                .insert(key.clone(), value);
            permit.send(key);
        }
        Ok::<_, E>(())
    }));

    stream::unfold(
        (rx, pending, Some(task)),
        |(mut rx, pending, task)| async move {
            if let Some(key) = rx.recv().await {
                let value = pending
                    .lock()
                    .expect("pending snapshots")
                    .remove(&key)
                    .expect("each queued key owns one value");
                return Some((Ok(value), (rx, pending, task)));
            }
            let error = task?.await.expect("snapshot producer failed").err()?;
            Some((Err(error), (rx, pending, None)))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn full_map_replaces_in_place_and_drains_before_failure() {
        let (reached, waiting) = oneshot::channel();
        let source = stream::iter([Ok(("a", 1)), Ok(("b", 1)), Ok(("a", 2))])
            .chain(stream::once(async move {
                reached.send(()).unwrap();
                Ok(("c", 1))
            }))
            .chain(stream::once(async { Err("disconnected") }));
        let output = latest_by(source, NonZeroUsize::new(2).unwrap(), |p| p.0);
        tokio::pin!(output);
        waiting.await.unwrap();
        assert_eq!(output.next().await, Some(Ok(("a", 2))));
        assert_eq!(output.next().await, Some(Ok(("b", 1))));
        assert_eq!(output.next().await, Some(Ok(("c", 1))));
        assert_eq!(output.next().await, Some(Err("disconnected")));
        assert_eq!(output.next().await, None);
    }

    #[tokio::test]
    async fn dropping_output_releases_a_waiting_source() {
        let (started, ready) = oneshot::channel();
        let (mut stop, waiting) = oneshot::channel::<()>();
        let source = stream::once(async move {
            started.send(()).unwrap();
            waiting.await
        });
        let output = latest_by(source, NonZeroUsize::MIN, |()| ());
        ready.await.unwrap();
        drop(output);
        stop.closed().await;
    }
}
