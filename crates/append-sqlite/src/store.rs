//! Reads blocks of any state of a volume, through a cache for all who read it.
use crate::{
    journal::{base, get, Object, State, BLOCK},
    map::Place,
};
use anyhow::Result;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use s3_proxy_client::append::AppendClient;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Mutex, MutexGuard, PoisonError},
};

/// Data objects are read in pieces of this size.
const CHUNK: u32 = 128 * 1024;
/// Lets different parts of the cache change at the same time.
const SHARDS: usize = 16;
/// Parts of the volume that can be fetched independently of each other.
const FETCHES: usize = 256;

/// An object and a position in it.
type Key = (u64, u32);

/// Bounded map that forgets its oldest entries.
#[derive(Default)]
struct Cache {
    used: usize,
    entries: HashMap<Key, Bytes>,
    order: VecDeque<Key>,
}

impl Cache {
    fn insert(&mut self, key: Key, bytes: Bytes, limit: usize) {
        self.used += bytes.len();
        match self.entries.insert(key, bytes) {
            Some(old) => self.used -= old.len(),
            None => self.order.push_back(key),
        }
        while self.used > limit {
            let Some(key) = self.order.pop_front() else {
                break;
            };
            self.used -= self.entries.remove(&key).map_or(0, |bytes| bytes.len());
        }
    }
}

struct Shared {
    limit: usize,
    shards: Vec<Mutex<Cache>>,
}

impl Shared {
    fn new(limit: usize) -> Self {
        let shards = (0..SHARDS).map(|_| Mutex::default()).collect();
        Self {
            limit: limit / SHARDS,
            shards,
        }
    }

    fn shard(&self, key: Key) -> MutexGuard<'_, Cache> {
        let shard = &self.shards[mix(key) % SHARDS];
        shard.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, key: Key) -> Option<Bytes> {
        self.shard(key).entries.get(&key).cloned()
    }

    fn insert(&self, key: Key, bytes: Bytes) {
        self.shard(key).insert(key, bytes, self.limit);
    }
}

fn mix(key: Key) -> usize {
    let number = key.0 << 20 ^ u64::from(key.1 / BLOCK as u32);
    (number.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40) as usize
}

pub struct Store {
    pub client: AppendClient,
    pub base: String,
    blocks: Shared,
    chunks: Shared,
    fetches: Vec<tokio::sync::Mutex<()>>,
}

impl Store {
    /// Uses this many bytes for the cache.
    pub fn new(client: &AppendClient, name: &str, cache: usize) -> Self {
        Self {
            client: client.clone(),
            base: base(name),
            blocks: Shared::new(cache / 2),
            chunks: Shared::new(cache / 2),
            fetches: (0..FETCHES).map(|_| Default::default()).collect(),
        }
    }

    /// Remember blocks that `state` has just got.
    pub fn insert(&self, state: &State, contents: &BTreeMap<u32, Bytes>) {
        for (&block, bytes) in contents {
            if let Some(place) = state.map.get(block) {
                self.blocks.insert(cached(state, place), bytes.clone());
            }
        }
    }

    /// Copy a part of a block if it is in memory. Blocks never written are zeros.
    pub fn known(&self, state: &State, block: u32, source: usize, output: &mut [u8]) -> bool {
        let Some(place) = state.map.get(block) else {
            output.fill(0);
            return true;
        };
        let length = output.len();
        if let Some(bytes) = self.blocks.get(cached(state, place)) {
            output.copy_from_slice(&bytes[source..source + length]);
            return true;
        }
        let at = place.offset + source as u32;
        let within = (at % CHUNK) as usize;
        let key = (state.objects[place.object as usize].id, at / CHUNK);
        // The last chunk of a journal object can have been read when it was shorter.
        let chunk = self.chunks.get(key);
        let part = chunk.as_ref().and_then(|c| c.get(within..within + length));
        part.map(|part| output.copy_from_slice(part)).is_some()
    }

    /// Read parts of blocks.
    pub async fn read(
        &self,
        state: &State,
        wanted: Vec<(u32, Piece)>,
        output: &mut [u8],
    ) -> Result<()> {
        // The parts to copy from each chunk of an object.
        let mut missing: BTreeMap<(u32, u32), Vec<Piece>> = BTreeMap::new();
        for (block, piece) in wanted {
            let target = &mut output[piece.target..piece.target + piece.length];
            if self.known(state, block, piece.source, target) {
                continue;
            }
            let Some(place) = state.map.get(block) else {
                continue;
            };
            let Piece {
                source,
                mut target,
                mut length,
            } = piece;
            let mut at = place.offset + source as u32;
            while length > 0 {
                let source = (at % CHUNK) as usize;
                let n = length.min(CHUNK as usize - source);
                let piece = Piece {
                    source,
                    target,
                    length: n,
                };
                let chunk = missing.entry((place.object, at / CHUNK));
                chunk.or_default().push(piece);
                (at, target, length) = (at + n as u32, target + n, length - n);
            }
        }
        let fetches = missing.into_iter().map(|((object, chunk), pieces)| {
            let object = &state.objects[object as usize];
            let end = pieces.iter().map(|p| p.source + p.length).max();
            async move { anyhow::Ok((pieces, self.chunk(object, chunk, end).await?)) }
        });
        let mut fetches = stream::iter(fetches).buffer_unordered(16);
        while let Some((pieces, bytes)) = fetches.try_next().await? {
            pieces.iter().for_each(|piece| piece.copy(&bytes, output));
        }
        Ok(())
    }

    /// Fetch what these blocks need that is not in memory yet.
    pub async fn prefetch(&self, state: &State, blocks: std::ops::Range<u32>) -> Result<()> {
        let places = blocks.filter_map(|block| state.map.get(block));
        let places = places.filter(|&place| self.blocks.get(cached(state, place)).is_none());
        let chunks: BTreeSet<_> = places
            .flat_map(|place| {
                let last = place.offset + BLOCK as u32 - 1;
                [place.offset, last].map(|at| (place.object, at / CHUNK))
            })
            .collect();
        let fetches = chunks.into_iter().map(|(object, chunk)| {
            let object = &state.objects[object as usize];
            async move { self.chunk(object, chunk, Some(1)).await.map(drop) }
        });
        let fetches = stream::iter(fetches).buffer_unordered(16);
        fetches.try_collect().await
    }

    /// Fetch a chunk once for all who want it.
    async fn chunk(&self, object: &Object, chunk: u32, end: Option<usize>) -> Result<Bytes> {
        let key = (object.id, chunk);
        let known = || {
            self.chunks
                .get(key)
                .filter(|bytes| Some(bytes.len()) >= end)
        };
        if let Some(bytes) = known() {
            return Ok(bytes);
        }
        let _one = self.fetches[mix((key.0, chunk * BLOCK as u32)) % FETCHES]
            .lock()
            .await;
        if let Some(bytes) = known() {
            return Ok(bytes);
        }
        let start = chunk * CHUNK;
        let end = object.length.min(start + CHUNK);
        let bytes = get(&self.client, &object.key, start.into()..end.into()).await?;
        self.chunks.insert(key, bytes.clone());
        Ok(bytes)
    }
}

fn cached(state: &State, place: Place) -> Key {
    (state.objects[place.object as usize].id, place.offset)
}

/// A part of a block or chunk, and where it goes.
pub struct Piece {
    pub source: usize,
    pub target: usize,
    pub length: usize,
}

impl Piece {
    pub fn copy(&self, chunk: &[u8], output: &mut [u8]) {
        let bytes = &chunk[self.source..self.source + self.length];
        output[self.target..self.target + self.length].copy_from_slice(bytes);
    }
}
