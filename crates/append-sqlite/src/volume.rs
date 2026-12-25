//! An open volume: a sparse file whose changes are committed atomically.
use crate::journal::{
    base, blocks, get, load, now, page, put, replay, retire, unique, At, Conflict, Gone, Header,
    Object, Place, State, BLOCK, FRAME, PART,
};
use anyhow::{ensure, Result};
use bytes::{Bytes, BytesMut};
use futures::{stream, StreamExt, TryStreamExt};
use s3_proxy_client::append::AppendClient;
use std::collections::{BTreeMap, HashMap, VecDeque};

/// Largest payload that is stored in the journal with its commit.
const INLINE: usize = 256 * 1024;
/// Data objects are read in pieces of this size.
const CHUNK: u32 = 128 * 1024;

/// Bounded map that forgets its oldest entries. Keys are positions in objects.
struct Cache {
    limit: usize,
    used: usize,
    entries: HashMap<(u32, u32), Bytes>,
    order: VecDeque<(u32, u32)>,
}

impl Cache {
    fn new(limit: usize) -> Self {
        let (entries, order) = Default::default();
        Self {
            limit,
            used: 0,
            entries,
            order,
        }
    }

    fn insert(&mut self, key: (u32, u32), bytes: Bytes) {
        self.used += bytes.len();
        match self.entries.insert(key, bytes) {
            Some(old) => self.used -= old.len(),
            None => self.order.push_back(key),
        }
        while self.used > self.limit {
            let Some(key) = self.order.pop_front() else {
                break;
            };
            self.used -= self.entries.remove(&key).map_or(0, |bytes| bytes.len());
        }
    }

    fn clear(&mut self) {
        *self = Self::new(self.limit);
    }
}

/// A connection's own view. It changes only with `refresh` and `commit`.
pub struct Volume {
    client: AppendClient,
    base: String,
    writer: String,
    /// Makes request IDs and object names unique within this writer.
    attempt: u64,
    pub state: State,
    /// Bytes stored since the last checkpoint.
    pub written: u64,
    /// Written since the last commit, and the size to commit with it.
    dirty: BTreeMap<u32, Bytes>,
    size: u64,
    blocks: Cache,
    chunks: Cache,
}

impl Volume {
    pub async fn open(client: &AppendClient, name: &str, cache: usize) -> Result<Self> {
        let base = base(name);
        let state = load(client, &base, At::Latest).await?;
        ensure!(!state.deleted, "this database was deleted");
        let recent = state.objects.iter().filter(|o| o.born >= state.checkpoint);
        let written = recent.map(|object| u64::from(object.length)).sum();
        Ok(Self {
            written,
            client: client.clone(),
            base,
            writer: unique(),
            attempt: 0,
            size: state.size,
            state,
            dirty: BTreeMap::new(),
            blocks: Cache::new(cache / 2),
            chunks: Cache::new(cache / 2),
        })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub async fn set_size(&mut self, size: u64) -> Result<()> {
        if size < self.size {
            let within = size % BLOCK as u64;
            if within > 0 {
                // Clear the rest of the last block, in case the file grows again.
                let rest = (self.size - size).min(BLOCK as u64 - within);
                self.write_at(size, &vec![0; rest as usize]).await?;
            }
            // So must blocks read that the last commit still has.
            let end = blocks(size);
            self.dirty.split_off(&end);
            for (&block, _) in self.state.map.range(end..) {
                self.dirty.insert(block, Bytes::from_static(&[0; BLOCK]));
            }
        }
        self.size = size;
        Ok(())
    }

    /// Read bytes. Those past the end or never written are zeros.
    pub async fn read_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
        let end = offset + output.len() as u64;
        let mut wanted = Vec::new();
        for block in (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64) {
            let start = block * BLOCK as u64;
            let from = offset.max(start);
            let length = (end.min(start + BLOCK as u64) - from) as usize;
            let (within, target) = ((from - start) as usize, (from - offset) as usize);
            wanted.push((
                block as u32,
                Piece {
                    source: within,
                    target,
                    length,
                },
            ));
        }
        self.read(wanted, output).await
    }

    /// Read whole blocks in any order.
    pub async fn read_blocks(&mut self, blocks: &[u32]) -> Result<Vec<Bytes>> {
        let mut output = vec![0; blocks.len() * BLOCK];
        let wanted = blocks.iter().enumerate().map(|(i, &block)| {
            (
                block,
                Piece {
                    source: 0,
                    target: i * BLOCK,
                    length: BLOCK,
                },
            )
        });
        self.read(wanted.collect(), &mut output).await?;
        let output = Bytes::from(output);
        Ok((0..blocks.len())
            .map(|i| output.slice(i * BLOCK..(i + 1) * BLOCK))
            .collect())
    }

    async fn read(&mut self, wanted: Vec<(u32, Piece)>, output: &mut [u8]) -> Result<()> {
        output.fill(0);
        // The parts to copy from each chunk of an object.
        let mut missing: BTreeMap<(u32, u32), Vec<Piece>> = BTreeMap::new();
        for (block, piece) in wanted {
            let place = self.state.map.get(&block);
            let known = self.dirty.get(&block);
            let known = known.or_else(|| self.blocks.entries.get(&cached(place?)));
            if let Some(bytes) = known {
                piece.copy(bytes, output);
            } else if let Some(place) = place {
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
                    missing
                        .entry((place.object, at / CHUNK))
                        .or_default()
                        .push(piece);
                    (at, target, length) = (at + n as u32, target + n, length - n);
                }
            }
        }
        let mut fetches = Vec::new();
        for (key, pieces) in missing {
            let end = pieces.iter().map(|p| p.source + p.length).max();
            // The last chunk of a journal object can have been read when it was shorter.
            let chunk = self.chunks.entries.get(&key);
            match chunk.filter(|bytes| Some(bytes.len()) >= end) {
                Some(bytes) => pieces.iter().for_each(|piece| piece.copy(bytes, output)),
                None => fetches.push((key, pieces)),
            }
        }
        let (client, objects) = (&self.client, &self.state.objects);
        let fetches = fetches.into_iter().map(|(key, pieces)| async move {
            let object: &Object = &objects[key.0 as usize];
            let start = key.1 * CHUNK;
            let end = object.length.min(start + CHUNK);
            let bytes = get(client, &object.key, start.into()..end.into()).await?;
            anyhow::Ok((key, pieces, bytes))
        });
        let fetches: Vec<_> = stream::iter(fetches)
            .buffer_unordered(16)
            .try_collect()
            .await?;
        for (key, pieces, bytes) in fetches {
            pieces.iter().for_each(|piece| piece.copy(&bytes, output));
            self.chunks.insert(key, bytes);
        }
        Ok(())
    }

    /// Write into memory, until `commit`.
    pub async fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        let end = offset + bytes.len() as u64;
        ensure!(
            end.div_ceil(BLOCK as u64) < u32::MAX.into(),
            "database too large"
        );
        for block in (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64) {
            let start = block * BLOCK as u64;
            let (from, to) = (offset.max(start), end.min(start + BLOCK as u64));
            let source = &bytes[(from - offset) as usize..(to - offset) as usize];
            let contents = if source.len() == BLOCK {
                Bytes::copy_from_slice(source)
            } else {
                let mut whole = vec![0; BLOCK];
                self.read_at(start, &mut whole).await?;
                whole[(from - start) as usize..(to - start) as usize].copy_from_slice(source);
                whole.into()
            };
            self.dirty.insert(block as u32, contents);
        }
        self.size = self.size.max(end);
        Ok(())
    }

    /// Forget what was written if it is what was there before, which is how SQLite undoes
    /// changes that it had to write before the end of a transaction.
    pub async fn undo(&mut self) -> Result<()> {
        // Every other commit has a new change counter in the first page.
        let mut counters = [[0; 4]; 2];
        self.read_at(24, &mut counters[0]).await?;
        let dirty = std::mem::take(&mut self.dirty);
        let result = self.read_at(24, &mut counters[1]).await;
        self.dirty = dirty;
        result?;
        if counters[0] == counters[1] && self.is_unchanged().await? {
            self.dirty.clear();
        }
        Ok(())
    }

    /// Whether `commit` would change nothing.
    async fn is_unchanged(&mut self) -> Result<bool> {
        if self.size != self.state.size {
            return Ok(false);
        }
        let dirty = std::mem::take(&mut self.dirty);
        let mut same = true;
        for (block, bytes) in &dirty {
            let mut stored = vec![0; BLOCK];
            let read = self
                .read_at(u64::from(*block) * BLOCK as u64, &mut stored)
                .await;
            if read.is_err() || stored != *bytes {
                same = false;
                break;
            }
        }
        self.dirty = dirty;
        Ok(same)
    }

    /// Store everything written since the last commit, or fail with [`Conflict`] if
    /// someone else changed the contents since the last `refresh`. After any other
    /// error it is unknown whether the commit was stored.
    pub async fn commit(&mut self) -> Result<()> {
        if self.dirty.is_empty() && self.size == self.state.size {
            return Ok(());
        }
        self.dirty.split_off(&blocks(self.size));
        loop {
            let header = Header {
                size: self.size,
                ..Header::default()
            };
            match self.publish(header, self.dirty.clone(), INLINE).await {
                Err(error) if error.is::<Conflict>() => {
                    // Maintenance leaves the contents as they were, so go on after it.
                    if replay(&self.client, &self.base, &mut self.state, At::Latest).await? {
                        return Err(error);
                    }
                    self.forget();
                }
                Err(error) => return Err(error),
                Ok(()) => {
                    self.dirty.clear();
                    return Ok(());
                }
            }
        }
    }

    /// Store one commit at the current position.
    pub async fn publish(
        &mut self,
        header: Header,
        contents: BTreeMap<u32, Bytes>,
        inline: usize,
    ) -> Result<()> {
        self.attempt += 1;
        let (seq, attempt) = (self.state.seq, self.attempt);
        let mut runs: Vec<(u32, u32)> = Vec::new();
        let mut payload = BytesMut::with_capacity(contents.len() * BLOCK);
        for (&block, bytes) in &contents {
            match runs.last_mut() {
                Some((first, n)) if *first + *n == block => *n += 1,
                _ => runs.push((block, 1)),
            }
            payload.extend_from_slice(bytes);
        }
        let payload = payload.freeze();
        let separate = payload.len() > inline;
        let data = format!("{}/data/{}-{attempt:x}", self.base, self.writer);
        let header = Header {
            seq,
            time_ms: now(),
            runs,
            data: separate.then(|| data.clone()),
            ..header
        };
        let mut frame = vec![0; 8];
        serde_json::to_writer(&mut frame, &header)?;
        let head = frame.len();
        frame[..8].copy_from_slice(&(head as u64 - 8).to_le_bytes());
        if !separate {
            frame.extend_from_slice(&payload);
        }
        ensure!(
            frame.len() <= FRAME,
            "too many scattered pages in one transaction"
        );
        let length = frame.len();
        let parts: Vec<_> = (0..if separate { payload.len() } else { 0 })
            .step_by(PART)
            .map(|at| {
                let part = payload.slice(at..(at + PART).min(payload.len()));
                (format!("{data}-{}", at / PART), part)
            })
            .collect();
        let client = &self.client;
        let uploads = parts.clone().into_iter().map(|(key, part)| {
            let client = client.clone();
            async move { put(&client, &key, "payload", part, Some(0)).await }
        });
        stream::iter(uploads)
            .buffer_unordered(32)
            .try_collect::<()>()
            .await?;
        let id = format!("{}-{attempt:x}", self.writer);
        let key = page(&self.base, seq);
        let result = put(client, &key, &id, frame.into(), Some(self.state.offset)).await;
        if let Err(error) = result {
            if error.is::<Conflict>() {
                // No commit names these objects, so nobody else would ever remove them.
                for (key, _) in &parts {
                    if !retire(client, key).await.unwrap_or(false) {
                        break;
                    }
                }
            }
            return Err(error);
        }
        self.written += (head + payload.len()) as u64;
        self.state.apply(&self.base, &header, head, length);
        if header.collected.is_some() {
            self.forget();
        }
        for (block, bytes) in contents {
            let place = self.state.map[&block];
            self.blocks.insert(cached(&place), bytes);
        }
        Ok(())
    }

    /// Forget unwritten changes and move to the latest commit.
    pub async fn refresh(&mut self) -> Result<()> {
        self.follow().await?;
        ensure!(!self.state.deleted, "this database was deleted");
        Ok(())
    }

    /// Like `refresh`, also after the database was deleted.
    pub async fn follow(&mut self) -> Result<()> {
        self.dirty.clear();
        let collected = self.state.collected;
        match replay(&self.client, &self.base, &mut self.state, At::Latest).await {
            Err(error) if error.is::<Gone>() => {
                // This view is so old that maintenance has removed what follows it.
                self.state = load(&self.client, &self.base, At::Latest).await?;
                self.forget();
            }
            Err(error) => return Err(error),
            Ok(_) if self.state.collected != collected => self.forget(),
            Ok(_) => {}
        }
        self.size = self.state.size;
        Ok(())
    }

    /// Objects were renumbered, and the caches use their numbers.
    fn forget(&mut self) {
        self.blocks.clear();
        self.chunks.clear();
    }
}

fn cached(place: &Place) -> (u32, u32) {
    (place.object, place.offset)
}

struct Piece {
    source: usize,
    target: usize,
    length: usize,
}

impl Piece {
    fn copy(&self, chunk: &[u8], output: &mut [u8]) {
        let bytes = &chunk[self.source..self.source + self.length];
        output[self.target..self.target + self.length].copy_from_slice(bytes);
    }
}
