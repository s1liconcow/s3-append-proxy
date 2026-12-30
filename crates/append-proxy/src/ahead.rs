//! Fetches the segments of a read while the root is still being read.
//!
//! An object only grows, so the entries of a root seen earlier are in all later ones. The
//! read is answered from the root read for it. The older one only tells what to fetch
//! meanwhile, and what it got wrong is fetched again.
use crate::{
    lanes::overlap,
    snapshots::{Head, Root},
    window, AppendService, ProxyError,
};
use bytes::Bytes;
use futures::{future::BoxFuture, stream, FutureExt, StreamExt};
use hashlink::LinkedHashMap;
use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::time::timeout;

/// Memory for the roots of recently used objects.
const LIMIT: usize = 16 * 1024 * 1024;
/// Largest total size of the segments that are fetched ahead for one read.
pub(crate) const AHEAD: u64 = 4 * 1024 * 1024;

#[derive(Default)]
pub(super) struct Seen(Mutex<Roots>);

#[derive(Default)]
struct Roots {
    weight: usize,
    roots: LinkedHashMap<String, Arc<Root>>,
}

impl Seen {
    pub fn get(&self, key: &str) -> Option<Arc<Root>> {
        self.0.lock().unwrap().roots.to_back(key).cloned()
    }

    pub fn insert(&self, key: &str, root: &Arc<Root>) {
        let mut seen = self.0.lock().unwrap();
        let old = seen.roots.remove(key);
        seen.weight -= old.as_ref().map_or(0, |old| old.weight());
        // A slow reader must not bring back an older one.
        let newest = old.filter(|old| old.generation > root.generation);
        let root = newest.unwrap_or_else(|| root.clone());
        seen.weight += root.weight();
        seen.roots.insert(key.to_owned(), root);
        while seen.weight > LIMIT {
            let Some((_, root)) = seen.roots.pop_front() else {
                break;
            };
            seen.weight -= root.weight();
        }
    }

    pub fn remove(&self, key: &str) {
        let mut seen = self.0.lock().unwrap();
        let old = seen.roots.remove(key);
        seen.weight -= old.map_or(0, |old| old.weight());
    }
}

type Segments = HashMap<String, Bytes>;

/// Segments that are being fetched, or already are.
pub(super) enum Ahead {
    Fetching(BoxFuture<'static, Segments>),
    Done(Segments),
}

impl Ahead {
    pub async fn finish(self) -> Segments {
        match self {
            Self::Fetching(segments) => segments.await,
            Self::Done(segments) => segments,
        }
    }
}

/// The part of a range that an object of this length has.
fn within(range: &str, length: u64) -> Option<Range<u64>> {
    crate::parse_range(Some(range), length).ok()
}

impl AppendService {
    fn ahead(&self, key: &str, range: Option<&str>) -> Option<BoxFuture<'static, Segments>> {
        let root = self.seen.get(key)?;
        let entries = root.tail(&within(range?, root.length)?)?;
        if entries.is_empty() || entries.iter().map(|e| e.length).sum::<u64>() > AHEAD {
            return None;
        }
        let largest = entries.iter().map(|entry| entry.length).max()?;
        let window = window(&self.config, largest);
        let service = self.clone();
        let fetches = stream::iter(entries).map(move |entry| {
            let service = service.clone();
            async move {
                let bytes = timeout(service.config.io_timeout, service.segment_bytes(&entry));
                Some((entry.segment.clone(), bytes.await.ok()?.ok()?))
            }
        });
        let segments = fetches.buffer_unordered(window).filter_map(|s| async { s });
        Some(segments.collect().boxed())
    }

    /// Read the present root, and begin with the data of a range if it is known where.
    pub(super) async fn head_and_ahead(
        &self,
        key: &str,
        range: Option<&str>,
    ) -> Result<(Head, Ahead), ProxyError> {
        let Some(mut segments) = self.ahead(key, range) else {
            return Ok((self.head(key).await?, Ahead::Done(Segments::new())));
        };
        let (head, done) = overlap(self.head(key), &mut segments).await;
        Ok((head?, done.map_or(Ahead::Fetching(segments), Ahead::Done)))
    }
}
