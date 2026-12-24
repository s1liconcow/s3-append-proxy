//! Bounded cache of verified file bytes.
//!
//! Stored bytes are immutable, so entries never need invalidation. Freshness
//! comes from the catalog, which decides which bytes a read refers to.

use crate::model::{Object, UNIT};
use bytes::Bytes;
use hashlink::LruCache;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::Arc,
};
use tokio::sync::watch;

/// An object and the offset where a checksum unit starts.
pub type Key = (Object, u64);

struct Entries {
    units: LruCache<Key, Bytes>,
    bytes: usize,
}

pub struct Cache {
    capacity: usize,
    entries: Mutex<Entries>,
    loading: Arc<Mutex<HashMap<Key, watch::Receiver<()>>>>,
}

/// Permission to fetch one unit. Dropping it wakes everyone waiting for it.
pub struct Claim {
    key: Key,
    loading: Arc<Mutex<HashMap<Key, watch::Receiver<()>>>>,
    _done: watch::Sender<()>,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.loading.lock().remove(&self.key);
    }
}

pub enum Lookup {
    Hit(Bytes),
    /// The caller must fetch the unit.
    Miss(Claim),
    /// Another task is fetching it.
    Wait(watch::Receiver<()>),
}

impl Cache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(Entries {
                units: LruCache::new_unbounded(),
                bytes: 0,
            }),
            loading: Arc::default(),
        }
    }

    /// Find a unit of at least `length` bytes. A unit can grow when a later
    /// append extends it, so a cached prefix does not count.
    pub fn lookup(&self, key: Key, length: usize) -> Lookup {
        if let Some(bytes) = self.get(key, length) {
            return Lookup::Hit(bytes);
        }
        let mut loading = self.loading.lock();
        if let Some(wait) = loading.get(&key) {
            return Lookup::Wait(wait.clone());
        }
        // The previous loader stores its unit before it gives up the claim.
        if let Some(bytes) = self.get(key, length) {
            return Lookup::Hit(bytes);
        }
        let (done, wait) = watch::channel(());
        loading.insert(key, wait);
        Lookup::Miss(Claim {
            key,
            loading: self.loading.clone(),
            _done: done,
        })
    }

    fn get(&self, key: Key, length: usize) -> Option<Bytes> {
        let mut entries = self.entries.lock();
        entries
            .units
            .get(&key)
            .filter(|bytes| bytes.len() >= length)
            .map(|bytes| bytes.slice(..length))
    }

    pub fn insert(&self, key: Key, bytes: Bytes) {
        if bytes.len() > self.capacity {
            return;
        }
        let mut entries = self.entries.lock();
        entries.bytes += bytes.len();
        if let Some(old) = entries.units.insert(key, bytes) {
            entries.bytes -= old.len();
        }
        while entries.bytes > self.capacity {
            let Some((_, old)) = entries.units.remove_lru() else {
                break;
            };
            entries.bytes -= old.len();
        }
    }

    /// Store a piece as separate units, so evicting one frees its memory.
    pub fn fill(&self, object: Object, base: u64, bytes: &[u8]) {
        if self.capacity == 0 {
            return;
        }
        for (index, unit) in bytes.chunks(UNIT as usize).enumerate() {
            let at = base + index as u64 * u64::from(UNIT);
            self.insert((object, at), Bytes::copy_from_slice(unit));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eviction_respects_capacity_and_recency() {
        let cache = Cache::new(3 * UNIT as usize);
        let object = Object::Pack(1);
        cache.fill(object, 0, &vec![7; 3 * UNIT as usize]);
        assert!(cache.get((object, 0), 10).is_some());
        cache.fill(object, 1 << 20, &vec![8; UNIT as usize]);
        assert!(cache.get((object, 0), 10).is_some(), "recently used");
        assert!(cache.get((object, u64::from(UNIT)), 10).is_none());
        assert_eq!(cache.entries.lock().bytes, 3 * UNIT as usize);
    }

    #[test]
    fn a_grown_unit_misses_and_an_abandoned_claim_can_be_retaken() {
        let cache = Cache::new(1 << 20);
        let key = (Object::Epoch(1), 0);
        cache.insert(key, Bytes::from_static(b"abcd"));
        assert!(matches!(cache.lookup(key, 4), Lookup::Hit(_)));
        let Lookup::Miss(claim) = cache.lookup(key, 5) else {
            panic!("a short unit must miss");
        };
        assert!(matches!(cache.lookup(key, 5), Lookup::Wait(_)));
        drop(claim);
        assert!(matches!(cache.lookup(key, 5), Lookup::Miss(_)));
    }
}
