//! What one transaction sees and changes.
use crate::{
    hub::{compare, Snapshot, Txn},
    journal::{blocks, unique, Frame, BLOCK},
    map::Blocks,
    store::{Piece, Store},
};
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::{collections::BTreeMap, ops::Range, sync::Arc};

pub struct View {
    pub snapshot: Snapshot,
    /// Written since the last commit, and the size to commit with it.
    dirty: BTreeMap<u32, Bytes>,
    size: u64,
    /// Every block that the owner may have read and still know.
    pub reads: Blocks,
    scans: [Scan; 2],
}

/// Reads of blocks one after the other. A few may be left out, because the owner knows
/// them or they are of another kind.
#[derive(Clone, Copy, Default)]
struct Scan {
    last: u32,
    count: u32,
    /// Everything before this block was asked for.
    ahead: u32,
}

/// Blocks that a scan may leave out at once.
const GAP: u32 = 16;

impl View {
    pub fn new(snapshot: Snapshot) -> Self {
        Self {
            size: snapshot.size,
            snapshot,
            dirty: BTreeMap::new(),
            reads: Blocks::default(),
            scans: Default::default(),
        }
    }

    /// Note a read, and tell what a scan will probably read soon: at first a little, then up
    /// to `limit` blocks.
    pub fn scan(&mut self, block: u32, limit: u32) -> Option<Range<u32>> {
        let follows = |scan: &Scan| (1..=GAP).contains(&block.wrapping_sub(scan.last));
        let Some(i) = self.scans.iter().position(follows) else {
            // Forget the one that was not used last. A scan also reads other blocks between.
            self.scans.swap(0, 1);
            self.scans[0] = Scan {
                last: block,
                ..Scan::default()
            };
            return None;
        };
        let scan = &mut self.scans[i];
        (scan.last, scan.count) = (block, scan.count.saturating_add(1));
        let window = scan.count.saturating_mul(8).min(limit);
        let range = scan.ahead.max(block + 1)..block.saturating_add(window);
        let due = scan.count >= 4 && scan.ahead <= block.saturating_add(window / 2);
        if due && !range.is_empty() {
            scan.ahead = range.end;
        }
        if i == 1 {
            self.scans.swap(0, 1);
        }
        (due && !range.is_empty()).then_some(range)
    }

    /// Move to another state, and forget unwritten changes. The reads stay.
    pub fn reset(&mut self, snapshot: Snapshot) {
        self.dirty.clear();
        self.size = snapshot.size;
        self.snapshot = snapshot;
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub async fn set_size(&mut self, store: &Store, size: u64) -> Result<()> {
        if size < self.size {
            let within = size % BLOCK as u64;
            if within > 0 {
                // Clear the rest of the last block, in case the file grows again.
                let rest = (self.size - size).min(BLOCK as u64 - within);
                self.write_at(store, size, &vec![0; rest as usize]).await?;
            }
            // So must blocks read that the last commit still has.
            let end = blocks(size);
            self.dirty.split_off(&end);
            let layer = self.snapshot.layer.range(end..).map(|(&block, _)| block);
            let stored = self.snapshot.state.map.iter_from(end);
            for block in layer.chain(stored.map(|(block, _)| block)) {
                self.dirty.insert(block, Bytes::from_static(&[0; BLOCK]));
            }
        }
        self.size = size;
        Ok(())
    }

    /// Read bytes. Those past the end or never written are zeros.
    pub async fn read_at(&self, store: &Store, offset: u64, output: &mut [u8]) -> Result<()> {
        output.fill(0);
        let end = offset + output.len() as u64;
        let mut wanted = Vec::new();
        for block in (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64) {
            let start = block * BLOCK as u64;
            let from = offset.max(start);
            let piece = Piece {
                source: (from - start) as usize,
                target: (from - offset) as usize,
                length: (end.min(start + BLOCK as u64) - from) as usize,
            };
            let block = block as u32;
            let known = self.dirty.get(&block);
            match known.or_else(|| self.snapshot.layer.get(&block)) {
                Some(bytes) => piece.copy(bytes, output),
                None => wanted.push((block, piece)),
            }
        }
        match wanted.is_empty() {
            true => Ok(()),
            false => store.read(&self.snapshot.state, wanted, output).await,
        }
    }

    /// Remember that the owner knows these bytes.
    pub fn note(&mut self, offset: u64, length: usize) {
        let end = offset + length as u64;
        let blocks = (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64);
        blocks.for_each(|block| self.reads.insert(block as u32));
    }

    /// Write into memory, until the commit.
    pub async fn write_at(&mut self, store: &Store, offset: u64, bytes: &[u8]) -> Result<()> {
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
                self.read_at(store, start, &mut whole).await?;
                whole[(from - start) as usize..(to - start) as usize].copy_from_slice(source);
                whole.into()
            };
            let block = block as u32;
            // What did not change must not be in anybody's way.
            if start + BLOCK as u64 <= self.snapshot.size && self.has(store, block, &contents) {
                self.dirty.remove(&block);
            } else {
                self.dirty.insert(block, contents);
            }
        }
        self.size = self.size.max(end);
        Ok(())
    }

    /// Whether the last commit is known to have these contents.
    fn has(&self, store: &Store, block: u32, contents: &[u8]) -> bool {
        if let Some(bytes) = self.snapshot.layer.get(&block) {
            return bytes == contents;
        }
        let mut old = [0; BLOCK];
        store.known(&self.snapshot.state, block, 0, &mut old) && old == contents
    }

    /// Forget what was written if SQLite has rolled it back, after it had to write pages
    /// before the end of a transaction.
    pub async fn undo(&mut self, store: &Store) -> Result<()> {
        // Every commit counts up in the first page. The other pages do not tell, because
        // SQLite does not restore those that were free.
        let mut counters = [[0; 4]; 2];
        self.read_at(store, 24, &mut counters[0]).await?;
        let dirty = std::mem::take(&mut self.dirty);
        let result = self.read_at(store, 24, &mut counters[1]).await;
        if counters[0] != counters[1] || self.size != self.snapshot.size || result.is_err() {
            self.dirty = dirty;
        }
        result
    }

    /// Everything written since the last commit, or `None` if that is nothing.
    pub async fn txn(&mut self, store: &Store) -> Result<Option<Txn>> {
        if self.dirty.is_empty() && self.size == self.snapshot.size {
            return Ok(None);
        }
        self.dirty.split_off(&blocks(self.size));
        let (mut pages, mut rest) = (self.size != self.snapshot.size, false);
        if let Some(new) = self.dirty.get(&0).cloned() {
            let dirty = std::mem::take(&mut self.dirty);
            let mut old = [0; BLOCK];
            let result = self.read_at(store, 0, &mut old).await;
            self.dirty = dirty;
            result?;
            let changed = compare(&old, &new);
            (pages, rest) = (pages | changed.0, changed.1);
        }
        Ok(Some(Txn {
            id: unique(),
            base: self.snapshot.base,
            reads: self.reads.clone(),
            pages,
            rest,
            size: self.size,
            writes: self.dirty.clone(),
        }))
    }

    /// Everything written is stored now. `frame` is the commit if it has nothing else.
    pub fn committed(&mut self, store: &Store, frame: Option<&Frame>) {
        let dirty = std::mem::take(&mut self.dirty);
        let snapshot = &mut self.snapshot;
        match frame.filter(|frame| frame.header.seq == snapshot.state.seq) {
            Some(frame) => {
                let state = Arc::make_mut(&mut snapshot.state);
                state.apply(&store.base, frame);
                snapshot.base.seq = state.seq;
                snapshot.base.accepted = None;
                snapshot.layer = Arc::default();
            }
            // Until the end of the transaction, it sees its own state and its changes,
            // but not what others have changed meanwhile.
            None => Arc::make_mut(&mut snapshot.layer).extend(dirty),
        }
        snapshot.size = self.size;
    }
}
