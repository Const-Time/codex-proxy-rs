//! Bounded, process-local sharing of display queries. Keys must include the caller's
//! complete data scope. Never use this cache for authorization, scheduling or billing.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use tokio::{
    sync::{Mutex, OnceCell},
    time::Instant,
};

struct Entry<K, V> {
    key: K,
    started: Instant,
    result: Arc<OnceCell<V>>,
}

pub(super) struct RecentQueries<K, V> {
    entries: Mutex<VecDeque<Entry<K, V>>>,
    capacity: usize,
    ttl: Duration,
}

impl<K: PartialEq + Clone, V: Clone> RecentQueries<K, V> {
    pub(super) fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: Mutex::new(VecDeque::new()),
            capacity,
            ttl,
        }
    }

    pub(super) async fn invalidate(&self, matches: impl Fn(&K) -> bool) {
        self.entries
            .lock()
            .await
            .retain(|entry| !matches(&entry.key));
    }

    pub(super) async fn get_or_try_init<E, F, Fut>(&self, key: &K, load: F) -> Result<V, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
    {
        let cell = {
            let mut entries = self.entries.lock().await;
            // Age results from the start of the read. Long-running queries can still
            // be shared while active, but cannot keep stale data alive after completion.
            entries.retain(|entry| {
                entry.started.elapsed() < self.ttl
                    || (!entry.result.initialized() && Arc::strong_count(&entry.result) > 1)
            });
            if let Some(entry) = entries.iter().find(|entry| &entry.key == key) {
                Arc::clone(&entry.result)
            } else {
                if entries.len() >= self.capacity {
                    entries.pop_front();
                }
                let result = Arc::new(OnceCell::new());
                entries.push_back(Entry {
                    key: key.clone(),
                    started: Instant::now(),
                    result: Arc::clone(&result),
                });
                result
            }
        };
        // No table lock spans IO. Cancellation and errors leave the cell retryable.
        cell.get_or_try_init(load).await.cloned()
    }
}
