//! Webhook request budgets, separate from sign-in's, so a flood of webhooks
//! cannot lock people out.

use std::collections::HashMap;
use std::hash::Hash;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Most tracked clients or endpoints before the least-recently-used entry is evicted.
const MAX_TRACKED: usize = 100_000;

/// Failure-window duration for per-client abusive traffic throttling.
const FAILURE_WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum ClientKey {
    V4(Ipv4Addr),
    /// IPv6 clients are aggregated to their `/64` prefix so rotating interface
    /// identifiers cannot evade per-address failure limits or exhaust memory.
    V6Prefix(u64),
}

fn client_key(address: IpAddr) -> ClientKey {
    match address {
        IpAddr::V4(v4) => ClientKey::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => ClientKey::V4(v4),
            None => ClientKey::V6Prefix((u128::from(v6) >> 64) as u64),
        },
    }
}

struct LruNode<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Fixed-capacity LRU map with O(1) lookup, promotion, removal, and tail eviction.
pub(crate) struct BoundedLru<K, V> {
    capacity: usize,
    index: HashMap<K, usize>,
    entries: Vec<Option<LruNode<K, V>>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl<K, V> BoundedLru<K, V>
where
    K: Eq + Hash + Clone,
{
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "BoundedLru capacity must be non-zero");
        Self {
            capacity,
            index: HashMap::new(),
            entries: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.index.len()
    }

    fn unlink(&mut self, slot: usize) {
        let (prev, next) = {
            let node = self.entries[slot].as_mut().expect("occupied LRU slot");
            (node.prev.take(), node.next.take())
        };
        match prev {
            Some(p) => self.entries[p].as_mut().expect("valid prev slot").next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.entries[n].as_mut().expect("valid next slot").prev = prev,
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, slot: usize) {
        let old_head = self.head;
        {
            let node = self.entries[slot].as_mut().expect("occupied LRU slot");
            node.prev = None;
            node.next = old_head;
        }
        match old_head {
            Some(h) => self.entries[h].as_mut().expect("valid head slot").prev = Some(slot),
            None => self.tail = Some(slot),
        }
        self.head = Some(slot);
    }

    fn move_to_front(&mut self, slot: usize) {
        if self.head == Some(slot) {
            return;
        }
        self.unlink(slot);
        self.push_front(slot);
    }

    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let &slot = self.index.get(key)?;
        self.move_to_front(slot);
        self.entries[slot].as_mut().map(|node| &mut node.value)
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        let slot = self.index.remove(key)?;
        self.unlink(slot);
        let node = self.entries[slot].take()?;
        self.free.push(slot);
        Some(node.value)
    }

    pub(crate) fn get_or_insert_with(&mut self, key: K, init: impl FnOnce() -> V) -> &mut V {
        if let Some(&slot) = self.index.get(&key) {
            self.move_to_front(slot);
            return &mut self.entries[slot]
                .as_mut()
                .expect("occupied LRU slot")
                .value;
        }
        let value = init();
        let slot = if self.index.len() >= self.capacity {
            let evict_slot = self.tail.expect("non-empty LRU has tail");
            self.unlink(evict_slot);
            let evicted = self.entries[evict_slot]
                .take()
                .expect("occupied LRU tail slot");
            self.index.remove(&evicted.key);
            evict_slot
        } else if let Some(slot) = self.free.pop() {
            slot
        } else {
            self.entries.push(None);
            self.entries.len() - 1
        };
        self.index.insert(key.clone(), slot);
        self.entries[slot] = Some(LruNode {
            key,
            value,
            prev: None,
            next: None,
        });
        self.push_front(slot);
        &mut self.entries[slot]
            .as_mut()
            .expect("inserted LRU slot")
            .value
    }
}

pub(crate) struct Limits {
    /// Token buckets per deployment and endpoint: tokens and the last refill.
    endpoints: Mutex<BoundedLru<(String, String), (f64, Instant)>>,
    /// Failed requests per deployment and client network key in the current minute.
    failures: Mutex<BoundedLru<(String, ClientKey), (u64, Instant)>>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            endpoints: Mutex::new(BoundedLru::new(MAX_TRACKED)),
            failures: Mutex::new(BoundedLru::new(MAX_TRACKED)),
        }
    }
}

impl Limits {
    /// Take one request from the endpoint's budget; `false` when it is spent.
    pub(crate) fn take(&self, key: (String, String), per_second: u64, burst: u64) -> bool {
        let mut buckets = self
            .endpoints
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let (tokens, refilled) = buckets.get_or_insert_with(key, || (burst as f64, now));
        let elapsed = now.duration_since(*refilled).as_secs_f64();
        *tokens = (*tokens + elapsed * per_second as f64).min(burst as f64);
        *refilled = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Whether the client already failed too often this minute.
    pub(crate) fn failing(&self, deployment: &str, client: IpAddr, per_minute: u64) -> bool {
        let mut failures = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (deployment.to_owned(), client_key(client));
        match failures.get_mut(&key) {
            Some((count, since)) if since.elapsed() < FAILURE_WINDOW => *count >= per_minute,
            Some(_) => {
                failures.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Count one failed request from the client.
    pub(crate) fn failed(&self, deployment: &str, client: IpAddr) {
        let mut failures = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let entry =
            failures.get_or_insert_with((deployment.to_owned(), client_key(client)), || (0, now));
        if entry.1.elapsed() >= FAILURE_WINDOW {
            *entry = (0, now);
        }
        entry.0 += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;

    fn limits_with_capacity(capacity: usize) -> Limits {
        Limits {
            endpoints: Mutex::new(BoundedLru::new(capacity)),
            failures: Mutex::new(BoundedLru::new(capacity)),
        }
    }

    #[test]
    fn ipv6_clients_aggregate_to_64_prefix_without_collapsing_ipv4_mapped() {
        let limits = Limits::default();
        let dep = "dep-1";
        let prefix1_a = IpAddr::V6("2001:db8:abcd:1::1".parse::<Ipv6Addr>().unwrap());
        let prefix1_b = IpAddr::V6("2001:db8:abcd:1::dead:beef".parse::<Ipv6Addr>().unwrap());
        let prefix2 = IpAddr::V6("2001:db8:abcd:2::1".parse::<Ipv6Addr>().unwrap());

        for _ in 0..5 {
            limits.failed(dep, prefix1_a);
        }
        assert!(limits.failing(dep, prefix1_b, 5));
        assert!(!limits.failing(dep, prefix2, 1));

        let v4 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
        let v4_mapped = IpAddr::V6("::ffff:192.0.2.1".parse::<Ipv6Addr>().unwrap());
        let other_v4_mapped = IpAddr::V6("::ffff:192.0.2.2".parse::<Ipv6Addr>().unwrap());

        for _ in 0..3 {
            limits.failed(dep, v4);
        }
        assert!(limits.failing(dep, v4_mapped, 3));
        assert!(!limits.failing(dep, other_v4_mapped, 1));
    }

    #[test]
    fn lru_evicts_coldest_entry_and_reuses_slots_without_wiping_active_limits() {
        let mut lru = BoundedLru::new(2);
        assert_eq!(*lru.get_or_insert_with("a", || 1), 1);
        assert_eq!(*lru.get_or_insert_with("b", || 2), 2);
        // Touch "a" so "b" becomes least recently used.
        assert_eq!(lru.get_mut(&"a").copied(), Some(1));
        assert_eq!(*lru.get_or_insert_with("c", || 3), 3);
        assert_eq!(lru.len(), 2);
        assert!(lru.get_mut(&"b").is_none());
        assert_eq!(lru.get_mut(&"a").copied(), Some(1));
        assert_eq!(lru.get_mut(&"c").copied(), Some(3));

        assert_eq!(lru.remove(&"a"), Some(1));
        assert_eq!(lru.len(), 1);
        assert_eq!(*lru.get_or_insert_with("d", || 4), 4);
        assert_eq!(lru.len(), 2);
        assert_eq!(lru.entries.len(), 2);

        // Endpoint overflow only evicts the oldest cold endpoint, keeping active limits intact.
        let limits = limits_with_capacity(2);
        let hot = ("dep".to_owned(), "hot".to_owned());
        let cold = ("dep".to_owned(), "cold".to_owned());
        let third = ("dep".to_owned(), "third".to_owned());

        assert!(limits.take(hot.clone(), 0, 1));
        assert!(!limits.take(hot.clone(), 0, 1));
        assert!(limits.take(cold.clone(), 0, 1));
        // Re-hitting hot keeps it MRU while cold is evicted by third.
        assert!(!limits.take(hot.clone(), 0, 1));
        assert!(limits.take(third, 0, 1));
        assert!(!limits.take(hot, 0, 1));
    }

    #[test]
    fn failure_flood_stays_bounded_at_max_tracked_and_keeps_recent_offenders_blocked() {
        let limits = Limits::default();
        let dep = "dep-flood";

        for idx in 0..(MAX_TRACKED + 5_000) {
            let prefix = 0x2001_0db8_0000_0000_u64 + idx as u64;
            let addr = IpAddr::V6(Ipv6Addr::from(u128::from(prefix) << 64 | 1));
            limits.failed(dep, addr);
            limits.failed(dep, addr);
        }

        let tracked = limits
            .failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert_eq!(tracked.len(), MAX_TRACKED);
        assert!(tracked.entries.len() <= MAX_TRACKED);
        drop(tracked);

        let oldest = IpAddr::V6(Ipv6Addr::from(
            u128::from(0x2001_0db8_0000_0000_u64) << 64 | 1,
        ));
        let newest = IpAddr::V6(Ipv6Addr::from(
            u128::from(0x2001_0db8_0000_0000_u64 + (MAX_TRACKED + 4_999) as u64) << 64 | 1,
        ));
        assert!(!limits.failing(dep, oldest, 2));
        assert!(limits.failing(dep, newest, 2));
    }

    #[test]
    fn expiry_resets_failure_window_and_poisoned_mutexes_recover() {
        let limits = Limits::default();
        let dep = "dep-window";
        let client = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9));

        {
            let mut failures = limits.failures.lock().unwrap();
            let expired = Instant::now() - FAILURE_WINDOW - Duration::from_secs(1);
            failures.get_or_insert_with((dep.to_owned(), client_key(client)), || (10, expired));
        }
        assert!(!limits.failing(dep, client, 5));
        assert_eq!(limits.failures.lock().unwrap().len(), 0);

        let shared = std::sync::Arc::new(Limits::default());
        let poison_endpoints = std::sync::Arc::clone(&shared);
        let _ = std::thread::spawn(move || {
            let _guard = poison_endpoints.endpoints.lock().unwrap();
            panic!("poison endpoints lock");
        })
        .join();
        let poison_failures = std::sync::Arc::clone(&shared);
        let _ = std::thread::spawn(move || {
            let _guard = poison_failures.failures.lock().unwrap();
            panic!("poison failures lock");
        })
        .join();

        assert!(shared.take((dep.to_owned(), "ep".to_owned()), 0, 1));
        assert!(!shared.take((dep.to_owned(), "ep".to_owned()), 0, 1));
        shared.failed(dep, client);
        assert!(shared.failing(dep, client, 1));
    }
}
