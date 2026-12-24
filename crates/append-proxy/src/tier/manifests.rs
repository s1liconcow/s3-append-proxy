//! Committed manifests kept decoded, so that a request on a long log need not
//! parse, copy and serialize every earlier entry again.
use append_core::{digest_hex, AppendError, Entry, Manifest};
use hashlink::LruCache;
use std::{
    collections::HashSet,
    hash::{BuildHasher, RandomState},
    sync::{Arc, LazyLock, OnceLock},
};

/// Seeded, so that a client cannot choose colliding request IDs.
static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);

const MAX_CACHE_BYTES: usize = 8 * 1024 * 1024;
/// Upper estimate of the memory for a record without entries.
const RECORD_BYTES: usize = 1024;

/// A committed manifest and its stored encoding.
#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub manifest: Manifest,
    /// What `serde_json::to_vec` returns for `manifest`.
    encoded: Vec<u8>,
    etag: OnceLock<String>,
    validated: bool,
    /// Hashes of all request IDs, once somebody asked for one.
    requests: OnceLock<HashSet<u64>>,
    /// Set while the database holds this version.
    saved: OnceLock<()>,
}

impl Record {
    pub fn new(manifest: Manifest) -> serde_json::Result<Self> {
        Ok(Self {
            requests: OnceLock::new(),
            saved: OnceLock::new(),
            encoded: serde_json::to_vec(&manifest)?,
            manifest,
            etag: OnceLock::new(),
            validated: false,
        })
    }

    pub fn decode(encoded: Vec<u8>) -> serde_json::Result<Self> {
        let manifest: Manifest = serde_json::from_slice(&encoded)?;
        Ok(Self {
            requests: OnceLock::new(),
            saved: OnceLock::from(()),
            manifest,
            encoded,
            etag: OnceLock::new(),
            validated: false,
        })
    }

    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    /// Note that the database holds it now, and return whether that is new.
    pub fn save(&self) -> bool {
        self.saved.set(()).is_ok()
    }

    pub fn etag(&self) -> &str {
        self.etag
            .get_or_init(|| format!("\"{}\"", digest_hex(&self.encoded)))
    }

    /// The entry of an earlier request with its generation.
    pub fn find(&self, request_id: &str) -> Option<(u64, &Entry)> {
        let hashes = self
            .requests
            .get_or_init(|| (self.manifest.entries.iter().map(|e| hash(&e.request_id))).collect());
        if !hashes.contains(&hash(request_id)) {
            return None;
        }
        (1..)
            .zip(&self.manifest.entries)
            .find(|(_, entry)| entry.request_id == request_id)
    }

    /// A planned entry keeps a valid manifest valid, so one full check after
    /// decoding is enough.
    pub fn validate(&self) -> Result<(), AppendError> {
        if self.validated {
            return Ok(());
        }
        self.manifest.validate()
    }

    /// Add the entry planned against this manifest, which was validated.
    pub fn push(&mut self, entry: Entry) -> serde_json::Result<()> {
        let old = header(&self.manifest);
        let first = self.manifest.entries.is_empty();
        self.manifest.length = entry.offset + entry.length;
        self.manifest.generation += 1;
        if let Some(hashes) = self.requests.get_mut() {
            hashes.insert(hash(&entry.request_id));
        }
        self.manifest.entries.push(entry);
        self.etag = OnceLock::new();
        self.validated = true;
        self.saved = OnceLock::new();
        if self.encoded.starts_with(old.as_bytes()) && self.encoded.ends_with(b"]}") {
            // Only the header and the end of the list change.
            self.encoded.truncate(self.encoded.len() - 2);
            if !first {
                self.encoded.push(b',');
            }
            serde_json::to_writer(&mut self.encoded, self.manifest.entries.last().unwrap())?;
            self.encoded.extend_from_slice(b"]}");
            self.encoded
                .splice(..old.len(), header(&self.manifest).into_bytes());
        } else {
            self.encoded = serde_json::to_vec(&self.manifest)?;
        }
        Ok(())
    }

    /// Take back the entry added last.
    pub fn pop(&mut self) -> serde_json::Result<()> {
        if let Some(entry) = self.manifest.entries.pop() {
            self.manifest.length = entry.offset;
            self.manifest.generation -= 1;
            self.requests = OnceLock::new();
        }
        self.etag = OnceLock::new();
        self.encoded = serde_json::to_vec(&self.manifest)?;
        Ok(())
    }

    /// Upper estimate of the memory in use. Both forms hold the same strings,
    /// and either buffer may have spare capacity.
    fn cost(&self) -> usize {
        self.encoded.len() * 4 + RECORD_BYTES
    }
}

fn hash(request_id: &str) -> u64 {
    HASHER.hash_one(request_id)
}

/// The encoding up to the first entry.
fn header(manifest: &Manifest) -> String {
    format!(
        r#"{{"format":{},"generation":{},"length":{},"entries":["#,
        manifest.format, manifest.generation, manifest.length
    )
}

/// The most recently used records of one shard. It holds only what the store
/// has committed. An absent record is read from there, so one that leaves must
/// have been saved.
pub(super) struct Cache {
    records: LruCache<String, Arc<Record>>,
    bytes: usize,
    limit: usize,
}

impl Cache {
    pub fn new(state_limit: usize) -> Self {
        Self {
            records: LruCache::new_unbounded(),
            bytes: 0,
            limit: MAX_CACHE_BYTES.min(state_limit / 8),
        }
    }

    pub fn get(&mut self, key: &str) -> Option<&Arc<Record>> {
        self.records.get(key)
    }

    /// Add a record, and return those that had to leave or did not fit.
    pub fn insert(&mut self, key: &str, record: Arc<Record>) -> Vec<(String, Arc<Record>)> {
        self.remove(key);
        let added = cost(key, &record);
        if added > self.limit {
            return vec![(key.to_owned(), record)];
        }
        self.bytes += added;
        self.records.insert(key.to_owned(), record);
        let mut evicted = Vec::new();
        while self.bytes > self.limit {
            let Some((key, record)) = self.records.remove_lru() else {
                break;
            };
            self.bytes -= cost(&key, &record);
            evicted.push((key, record));
        }
        evicted
    }

    pub fn records(&self) -> impl Iterator<Item = (&String, &Arc<Record>)> {
        self.records.iter()
    }

    pub fn remove(&mut self, key: &str) -> Option<Arc<Record>> {
        let record = self.records.remove(key)?;
        self.bytes -= cost(key, &record);
        Some(record)
    }

    pub fn clear(&mut self) {
        self.records.clear();
        self.bytes = 0;
    }
}

fn cost(key: &str, record: &Record) -> usize {
    key.len() + record.cost()
}

#[cfg(test)]
mod tests {
    use super::*;
    use append_core::{plan_append, AppendInput, AppendPlan};

    fn grown(entries: u64) -> Record {
        let mut record = Record::new(Manifest::default()).unwrap();
        for i in 0..entries {
            let input = AppendInput::from_bytes("log", &format!("\"{i}\\"), b"payload", None);
            let AppendPlan::Commit { manifest, receipt } =
                plan_append(&record.manifest, &input, usize::MAX).unwrap()
            else {
                panic!("append was not new");
            };
            record.push(Entry::from_commit(&input, &receipt)).unwrap();
            assert_eq!(record.manifest, manifest);
        }
        record
    }

    #[test]
    fn extended_encoding_and_validator_equal_a_full_encoding() {
        // The header grows at 10 and 100 entries.
        for entries in [0, 1, 2, 9, 10, 11, 99, 100, 101] {
            let record = grown(entries);
            assert_eq!(
                record.encoded(),
                serde_json::to_vec(&record.manifest).unwrap()
            );
            assert_eq!(
                record.etag(),
                crate::manifest_etag(&record.manifest).unwrap()
            );
        }
        // A copy must not keep the validator of the shorter manifest.
        let old = grown(3);
        old.etag();
        let mut next = old.clone();
        let last = grown(4);
        next.push(last.manifest.entries[3].clone()).unwrap();
        assert_eq!(next.etag(), last.etag());
        assert_ne!(next.etag(), old.etag());
        next.pop().unwrap();
        assert_eq!(next.manifest, old.manifest);
        assert_eq!((next.encoded(), next.etag()), (old.encoded(), old.etag()));
    }

    #[test]
    fn cache_stays_within_its_limit_and_drops_the_least_recent() {
        let record = Arc::new(grown(100));
        let strings: usize = record
            .manifest
            .entries
            .iter()
            .map(|e| e.request_id.capacity() + e.sha256.capacity() + e.segment.capacity())
            .sum();
        let used = record.encoded.capacity()
            + record.manifest.entries.capacity() * size_of::<Entry>()
            + strings;
        assert!(used <= record.cost(), "{used} > {}", record.cost());

        let one = cost("0", &record);
        let mut cache = Cache::new(one * 3 * 8);
        for key in ["0", "1", "2"] {
            cache.insert(key, record.clone());
        }
        cache.get("0");
        assert!(cache.insert("2", record.clone()).is_empty());
        let evicted = cache.insert("3", record.clone());
        assert!(evicted.len() == 1 && evicted[0].0 == "1");
        assert_eq!(cache.bytes, one * 3);
        assert!(cache.get("1").is_none());
        assert!(["0", "2", "3"].iter().all(|key| cache.get(key).is_some()));

        // A record over the limit replaces nothing and leaves no older version.
        assert_eq!(cache.insert("0", Arc::new(grown(400))).len(), 1);
        assert!(cache.get("0").is_none());
        assert_eq!(cache.bytes, one * 2);
        cache.clear();
        assert!(cache.bytes == 0 && cache.get("2").is_none());
        assert_eq!(Cache::new(usize::MAX).limit, MAX_CACHE_BYTES);
    }
}
