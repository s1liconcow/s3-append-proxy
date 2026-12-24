//! File contents: staging, verified reads, read-ahead, write-back and repacking.

use crate::{
    cache::{Claim, Lookup},
    model::*,
    ops::{fail, Errno, Op, Out, Payload, Res},
    store::pack_name,
    volume::{epoch_name, Volume},
};
use anyhow::{ensure, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::{stream, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{
    sync::{oneshot, OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
    time::Instant,
};

/// Writes up to this size travel inside the journal frame.
pub const INLINE: usize = 16 * 1024;
pub const PACK: usize = 4 * 1024 * 1024;
const MAX_AHEAD: u64 = 32 * 1024 * 1024;
/// Small writes to one file before its storage is repacked.
const REPACK_AFTER: u32 = 256;

/// Sequential-read detection for one open file.
#[derive(Default)]
pub struct Stream(Mutex<Ahead>);

#[derive(Default)]
struct Ahead {
    next: u64,
    window: u64,
    fetched: u64,
}

pub struct Dirty {
    files: Mutex<HashMap<u64, Arc<tokio::sync::Mutex<DirtyFile>>>>,
    budget: Arc<Semaphore>,
}

impl Dirty {
    pub fn new(bytes: usize) -> Self {
        // One maximum-size write must always fit.
        let bytes = bytes.clamp(2 * s3afs::protocol::MAX_IO, Semaphore::MAX_PERMITS);
        Self {
            files: Mutex::default(),
            budget: Arc::new(Semaphore::new(bytes.min(u32::MAX as usize))),
        }
    }
}

/// Acknowledged writes to one file that have not committed yet.
#[derive(Default)]
struct DirtyFile {
    /// A contiguous run that is still growing.
    start: u64,
    run: BytesMut,
    since: Option<Instant>,
    permit: Option<OwnedSemaphorePermit>,
    clear_ids: bool,
    lease: u64,
    commits: Vec<JoinHandle<Res<()>>>,
    /// Resolves once the previous run is queued to commit.
    turn: Option<oneshot::Receiver<()>>,
    error: Option<Errno>,
    /// No longer in the table. Writers must look the file up again.
    detached: bool,
}

pub struct WriteOptions {
    /// Offset to write at, or end of file.
    pub at: Option<u64>,
    /// Allow acknowledging before the write is durable.
    pub behind: bool,
    pub lease: u64,
    pub clear_ids: bool,
    pub key: Option<String>,
}

impl WriteOptions {
    pub fn at(offset: u64) -> Self {
        Self {
            at: Some(offset),
            behind: false,
            lease: 0,
            clear_ids: false,
            key: None,
        }
    }
}

fn name(object: Object) -> String {
    match object {
        Object::Pack(id) => pack_name(id),
        Object::Epoch(epoch) => epoch_name(epoch),
    }
}

struct Unit {
    object: Object,
    at: u64,
    len: usize,
    sum: u32,
}

fn units(piece: &Piece) -> impl Iterator<Item = Unit> + '_ {
    piece.sums.iter().enumerate().map(|(index, sum)| {
        let skip = index as u32 * UNIT;
        Unit {
            object: piece.object,
            at: piece.base + u64::from(skip),
            len: (piece.size - skip).min(UNIT) as usize,
            sum: *sum,
        }
    })
}

impl Volume {
    /// Make bytes durable in packs, without publishing them in any file.
    async fn stage(&self, data: Bytes) -> Result<Vec<Extent>> {
        let count = data.len().div_ceil(PACK);
        stream::iter((0..count).map(|index| {
            let part = data.slice(index * PACK..data.len().min((index + 1) * PACK));
            async move {
                let mut id = [0; 16];
                getrandom::fill(&mut id)?;
                let id = u128::from_be_bytes(id);
                let sums = checksums(&part);
                self.store.put_pack(id, part.clone()).await?;
                self.cache.fill(Object::Pack(id), 0, &part);
                self.stats
                    .uploaded
                    .fetch_add(part.len() as u64, Ordering::Relaxed);
                Ok(Extent::whole(Object::Pack(id), 0, part.len() as u32, sums))
            }
        }))
        .buffered(8)
        .try_collect()
        .await
    }

    async fn payload(&self, data: Bytes) -> Result<Payload> {
        if data.len() <= INLINE {
            let sum = crc32c::crc32c(&data);
            // Do not let a small slice keep a large request buffer alive.
            return Ok(Payload::Inline(data, sum));
        }
        self.stage(data).await.map(Payload::Stored)
    }

    /// Write one unit atomically and return its offset and length.
    pub async fn write(
        self: &Arc<Self>,
        ino: u64,
        data: Bytes,
        options: WriteOptions,
    ) -> Res<(u64, u64)> {
        let len = data.len() as u64;
        if len == 0 {
            return Ok((options.at.unwrap_or(0), 0));
        }
        if let Some(at) = options
            .at
            .filter(|_| options.behind && options.key.is_none())
        {
            self.write_behind(ino, at, data, &options).await?;
            return Ok((at, len));
        }
        self.flush(ino).await?;
        let receipt = options.key.map(|key| {
            let mut intent = ino.to_be_bytes().to_vec();
            intent.extend_from_slice(&options.at.map_or([255; 8], u64::to_be_bytes));
            intent.extend_from_slice(&crate::frame::digest(&data));
            (
                crate::frame::digest(key.as_bytes()),
                crate::frame::digest(&intent),
            )
        });
        let small = data.len() <= INLINE;
        let op = Op::Write {
            ino,
            at: options.at,
            data: self.payload(data).await?,
            len,
            receipt,
            clear_ids: options.clear_ids,
        };
        let outcome = self.enqueue(op, options.lease)?;
        match outcome.await.map_err(|_| Errno(libc::EIO))?? {
            Out::Wrote { start, count } => {
                if small {
                    self.count_small(ino, 1);
                }
                Ok((start, count))
            }
            _ => fail(libc::EIO),
        }
    }

    async fn write_behind(
        self: &Arc<Self>,
        ino: u64,
        at: u64,
        data: Bytes,
        options: &WriteOptions,
    ) -> Res<()> {
        if at
            .checked_add(data.len() as u64)
            .is_none_or(|end| end > i64::MAX as u64)
        {
            return fail(libc::EFBIG);
        }
        let permit = self
            .dirty
            .budget
            .clone()
            .acquire_many_owned(data.len() as u32)
            .await
            .map_err(|_| Errno(libc::EIO))?;
        let mut file = loop {
            let file = self.dirty.files.lock().entry(ino).or_default().clone();
            let file = file.lock_owned().await;
            if !file.detached {
                break file;
            }
        };
        if let Some(error) = file.error.take() {
            return Err(error);
        }
        // The file is marked as dirty, so nothing is lent from here on.
        self.recall([ino]).await;
        let end = file.start + file.run.len() as u64;
        let extends = at == end && file.lease == options.lease;
        if !file.run.is_empty() && !extends {
            self.publish_run(ino, &mut file);
        }
        if file.run.is_empty() {
            file.start = at;
            file.since = Some(Instant::now());
            file.lease = options.lease;
        }
        file.clear_ids |= options.clear_ids;
        match &mut file.permit {
            Some(held) => held.merge(permit),
            None => file.permit = Some(permit),
        }
        if file.run.is_empty() && data.len() >= PACK {
            file.run = BytesMut::from(data);
        } else {
            if file.run.capacity() == 0 && data.len() > INLINE {
                file.run.reserve(PACK + data.len());
            }
            file.run.extend_from_slice(&data);
        }
        if file.run.len() >= PACK {
            self.publish_run(ino, &mut file);
        }
        Ok(())
    }

    /// Upload the current run in the background. Runs upload in parallel, but
    /// queue to commit in the order they were written.
    fn publish_run(self: &Arc<Self>, ino: u64, file: &mut DirtyFile) {
        if file.run.is_empty() {
            return;
        }
        let data = std::mem::take(&mut file.run).freeze();
        let (start, lease) = (file.start, file.lease);
        let clear_ids = std::mem::take(&mut file.clear_ids);
        let permit = file.permit.take();
        let before = file.turn.take();
        let (queued, turn) = oneshot::channel();
        file.turn = Some(turn);
        file.commits.retain_mut(|commit| {
            if !commit.is_finished() {
                return true;
            }
            // A finished handle is ready, so polling it once yields its result.
            let result = futures::FutureExt::now_or_never(commit);
            if let Some(Err(error)) = result.map(|r| r.unwrap_or(fail(libc::EIO))) {
                file.error.get_or_insert(error);
            }
            false
        });
        let volume = self.clone();
        file.commits.push(tokio::spawn(async move {
            let _permit = permit;
            let len = data.len() as u64;
            let small = data.len() <= INLINE;
            let payload = volume.payload(data).await;
            if let Some(before) = before {
                // The sender is dropped if the previous run failed. Stop here
                // too, so that the file keeps a prefix of what was written.
                before.await.map_err(|_| Errno(libc::EIO))?;
            }
            let op = Op::Write {
                ino,
                at: Some(start),
                data: payload?,
                len,
                receipt: None,
                clear_ids,
            };
            let outcome = volume.enqueue(op, lease)?;
            let _ = queued.send(());
            outcome.await.map_err(|_| Errno(libc::EIO))??;
            if small {
                volume.count_small(ino, 1);
            }
            Ok(())
        }));
    }

    /// Commit acknowledged writes to a file, and report any that failed.
    pub async fn flush(self: &Arc<Self>, ino: u64) -> Res<()> {
        let Some(file) = self.dirty.files.lock().get(&ino).cloned() else {
            return Ok(());
        };
        let mut file = file.lock().await;
        if file.detached {
            return Ok(());
        }
        self.publish_run(ino, &mut file);
        let mut result = file.error.take().map_or(Ok(()), Err);
        while !file.commits.is_empty() {
            // Keep the handle in place until it finishes, in case this call is
            // cancelled.
            let outcome = (&mut file.commits[0]).await.unwrap_or(fail(libc::EIO));
            file.commits.remove(0);
            result = result.and(outcome);
        }
        file.detached = true;
        self.dirty.files.lock().remove(&ino);
        result
    }

    /// Flush without consuming an error that a writer still has to see.
    async fn settle(self: &Arc<Self>, ino: u64) {
        if let Err(error) = self.flush(ino).await {
            let file = self.dirty.files.lock().entry(ino).or_default().clone();
            let mut file = file.lock().await;
            if !file.detached {
                file.error.get_or_insert(error);
            }
        }
    }

    pub(crate) fn is_dirty(&self, ino: u64) -> bool {
        self.dirty.files.lock().contains_key(&ino)
    }

    /// Make this gateway's earlier writes visible before observing a file.
    pub(crate) async fn observe(self: &Arc<Self>, ino: u64) -> Res<()> {
        if self.is_dirty(ino) {
            self.settle(ino).await;
        }
        self.refresh_for(&[ino]).await
    }

    /// Start publishing runs that stopped growing, so other gateways see them.
    pub(crate) async fn flush_idle(self: &Arc<Self>) {
        let files: Vec<_> = self
            .dirty
            .files
            .lock()
            .iter()
            .map(|(ino, file)| (*ino, file.clone()))
            .collect();
        for (ino, file) in files {
            let Ok(mut file) = file.try_lock() else {
                continue;
            };
            let idle = Duration::from_secs(1);
            if !file.detached && file.since.is_some_and(|since| since.elapsed() >= idle) {
                self.publish_run(ino, &mut file);
            }
        }
    }

    pub async fn flush_all(self: &Arc<Self>) -> Res<()> {
        let files: Vec<_> = self.dirty.files.lock().keys().copied().collect();
        let mut result = Ok(());
        for ino in files {
            result = result.and(self.flush(ino).await);
        }
        result
    }

    /// The file size and the stored extents covering a range, from one revision.
    fn plan(&self, ino: u64, offset: u64, len: u64) -> Res<(u64, Vec<(u64, Extent)>)> {
        let state = self.state();
        let value = state
            .catalog
            .get(&inode_key(ino))
            .ok_or(Errno(libc::ESTALE))?;
        let size = decode::<Inode>(value)?.size;
        let end = size.min(offset.saturating_add(len));
        let mut plan = Vec::new();
        if offset >= end {
            return Ok((size, plan));
        }
        let (first, low, high) = (
            extent_key(ino, 0),
            extent_key(ino, offset + 1),
            extent_key(ino, end),
        );
        let before = state.catalog.range(&first, &low).next_back();
        for (key, value) in before.into_iter().chain(state.catalog.range(&low, &high)) {
            let extent = Extent::decode(value)?;
            let start = key_tail(key);
            let stop = start + u64::from(extent.len);
            let (from, to) = (offset.max(start), end.min(stop));
            if from < to {
                plan.push((
                    from,
                    extent.slice((from - start) as u32, (to - start) as u32),
                ));
            }
        }
        Ok((size, plan))
    }

    /// Read committed bytes. Returns fewer than `len` only at end of file.
    pub async fn read(
        self: &Arc<Self>,
        ino: u64,
        offset: u64,
        len: usize,
        stream: Option<&Stream>,
    ) -> Res<Bytes> {
        self.observe(ino).await?;
        let (size, plan) = self.plan(ino, offset, len as u64)?;
        let end = size.min(offset.saturating_add(len as u64));
        if offset >= end {
            return Ok(Bytes::new());
        }
        if plan.len() > 64 {
            let small = plan
                .iter()
                .filter(|(_, extent)| extent.len as usize <= INLINE);
            if small.count() > plan.len() / 2 {
                self.count_small(ino, REPACK_AFTER);
            }
        }
        if let Some(stream) = stream {
            self.read_ahead(ino, offset, end, size, stream);
        }
        let pieces: Vec<&Piece> = plan.iter().map(|(_, extent)| &extent.piece).collect();
        let found = self.fetch(&pieces).await?;
        if let ([(at, extent)], [units]) = (plan.as_slice(), found.as_slice()) {
            if *at == offset && units.len() == 1 && u64::from(extent.len) == end - offset {
                let skip = extent.piece.skip as usize;
                return Ok(units[0].slice(skip..skip + extent.len as usize));
            }
        }
        let mut out = BytesMut::with_capacity((end - offset) as usize);
        for ((at, extent), units) in plan.iter().zip(&found) {
            // Gaps between extents are holes.
            out.resize((at - offset) as usize, 0);
            let (mut skip, mut left) = (extent.piece.skip as usize, extent.len as usize);
            for unit in units {
                let count = left.min(unit.len() - skip);
                out.extend_from_slice(&unit[skip..skip + count]);
                (skip, left) = (0, left - count);
            }
        }
        out.resize((end - offset) as usize, 0);
        Ok(out.freeze())
    }

    fn read_ahead(self: &Arc<Self>, ino: u64, offset: u64, end: u64, size: u64, stream: &Stream) {
        let mut ahead = stream.0.lock();
        if offset != ahead.next || offset == 0 && end < size.min(64 * 1024) {
            *ahead = Ahead {
                next: end,
                window: 0,
                fetched: end,
            };
            return;
        }
        ahead.next = end;
        // Kernel requests of one application read arrive separately, so grow
        // the window with the distance read rather than with the call count.
        let limit = MAX_AHEAD.min(self.options.cache_bytes as u64 / 4);
        ahead.window = (ahead.window * 2).clamp(PACK as u64, limit.max(PACK as u64));
        let from = ahead.fetched.max(end);
        let to = size.min(end + ahead.window);
        if from >= to || (from > end + ahead.window / 2 && to < size) {
            return;
        }
        ahead.fetched = to;
        drop(ahead);
        let volume = self.clone();
        tokio::spawn(async move {
            // Errors surface when the bytes are actually read.
            if let Ok((_, plan)) = volume.plan(ino, from, to - from) {
                let pieces: Vec<_> = plan.iter().map(|(_, extent)| &extent.piece).collect();
                let _ = volume.fetch(&pieces).await;
            }
        });
    }

    /// Load the units of each piece, through the cache.
    async fn fetch(&self, pieces: &[&Piece]) -> Result<Vec<Vec<Bytes>>> {
        let wanted: Vec<(usize, Unit)> = pieces
            .iter()
            .enumerate()
            .flat_map(|(index, piece)| units(piece).map(move |unit| (index, unit)))
            .collect();
        let mut found: Vec<Option<Bytes>> = vec![None; wanted.len()];
        loop {
            let (mut claims, mut waits) = (Vec::new(), Vec::new());
            for (slot, (_, unit)) in wanted.iter().enumerate() {
                if found[slot].is_some() {
                    continue;
                }
                match self.cache.lookup((unit.object, unit.at), unit.len) {
                    Lookup::Hit(bytes) => found[slot] = Some(bytes),
                    Lookup::Miss(claim) => claims.push((slot, claim)),
                    Lookup::Wait(wait) => waits.push(wait),
                }
            }
            let stats = &self.stats;
            stats
                .cache_misses
                .fetch_add(claims.len() as u64, Ordering::Relaxed);
            if claims.is_empty() && waits.is_empty() {
                stats
                    .cache_hits
                    .fetch_add(wanted.len() as u64, Ordering::Relaxed);
                break;
            }
            claims.sort_by_key(|(slot, _)| (wanted[*slot].1.object, wanted[*slot].1.at));
            // One request can cover neighboring units with small gaps.
            let mut runs: Vec<Vec<(usize, Claim)>> = Vec::new();
            for (slot, claim) in claims {
                let unit = &wanted[slot].1;
                let joins = runs.last().is_some_and(|run| {
                    let first = &wanted[run[0].0].1;
                    let last = &wanted[run[run.len() - 1].0].1;
                    let end = last.at + last.len as u64;
                    first.object == unit.object
                        && unit.at.saturating_sub(end) <= u64::from(UNIT)
                        && unit.at + unit.len as u64 - first.at <= PACK as u64
                });
                if joins {
                    runs.last_mut().unwrap().push((slot, claim));
                } else {
                    runs.push(vec![(slot, claim)]);
                }
            }
            let wanted = &wanted;
            let loaded: Vec<Vec<(usize, Bytes)>> = stream::iter(runs)
                .map(|run| async move {
                    let slots: Vec<_> = run.iter().map(|(slot, _)| *slot).collect();
                    let result = self.fetch_run(wanted, &slots).await;
                    // Claims last until the cache holds the units.
                    drop(run);
                    result
                })
                .buffer_unordered(16)
                .try_collect()
                .await?;
            for (slot, bytes) in loaded.into_iter().flatten() {
                found[slot] = Some(bytes);
            }
            for mut wait in waits {
                // Resolves when the loader finishes or gives up.
                let _ = wait.changed().await;
            }
        }
        let mut result: Vec<Vec<Bytes>> = pieces.iter().map(|_| Vec::new()).collect();
        for ((piece, _), bytes) in wanted.iter().zip(found) {
            result[*piece].push(bytes.expect("loaded above"));
        }
        Ok(result)
    }

    async fn fetch_run(
        &self,
        wanted: &[(usize, Unit)],
        slots: &[usize],
    ) -> Result<Vec<(usize, Bytes)>> {
        let first = &wanted[slots[0]].1;
        let end = slots
            .iter()
            .map(|slot| wanted[*slot].1.at + wanted[*slot].1.len as u64)
            .max()
            .context("empty fetch")?;
        let name = name(first.object);
        let mut attempt = 0;
        loop {
            let bytes = self.store.transfer(&name, first.at..end).await?;
            self.stats
                .fetched
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            let mut loaded = Vec::with_capacity(slots.len());
            for slot in slots {
                let unit = &wanted[*slot].1;
                let start = (unit.at - first.at) as usize;
                let part = &bytes[start..start + unit.len];
                if crc32c::crc32c(part) != unit.sum {
                    break;
                }
                let part = Bytes::copy_from_slice(part);
                self.cache.insert((unit.object, unit.at), part.clone());
                loaded.push((*slot, part));
            }
            if loaded.len() == slots.len() {
                return Ok(loaded);
            }
            attempt += 1;
            ensure!(attempt < 3, "stored bytes of {name} fail their checksum");
        }
    }

    /// Track small writes, and repack a file once it has collected many.
    fn count_small(self: &Arc<Self>, ino: u64, writes: u32) {
        let mut small = self.small.lock();
        let count = small.entry(ino).or_default();
        // The top bit marks a file being repacked.
        if *count & 1 << 31 != 0 {
            return;
        }
        *count += writes;
        if *count < REPACK_AFTER {
            if small.len() > 65_536 {
                small.retain(|_, count| *count >= 16);
            }
            return;
        }
        *count = 1 << 31;
        drop(small);
        let volume = self.clone();
        tokio::spawn(async move {
            if let Err(error) = volume.repack(ino).await {
                tracing::debug!("repacking inode {ino} stopped: {error:#}");
            }
            volume.small.lock().remove(&ino);
        });
    }

    /// Combine neighboring small extents of a file into packs.
    pub async fn repack(&self, ino: u64) -> Result<()> {
        let mut from = 0;
        loop {
            // The last extent may still be growing, so leave it alone.
            let mut group: Vec<(u64, Extent)> = Vec::new();
            {
                let state = self.state();
                let (low, high) = (extent_key(ino, from), extents(ino).1);
                let mut rows = state.catalog.range(&low, &high).peekable();
                while let Some((key, value)) = rows.next() {
                    let (start, extent) = (key_tail(key), Extent::decode(value)?);
                    let bytes: u64 = group.iter().map(|(_, e)| u64::from(e.len)).sum();
                    let adjacent = group
                        .last()
                        .is_none_or(|(at, last)| at + u64::from(last.len) == start);
                    let small = extent.len < 4 * UNIT && rows.peek().is_some();
                    if small && adjacent && bytes + u64::from(extent.len) <= PACK as u64 {
                        group.push((start, extent));
                    } else if group.len() >= 16 {
                        break;
                    } else {
                        group.clear();
                        if small {
                            group.push((start, extent));
                        }
                    }
                }
            }
            if group.len() < 16 {
                return Ok(());
            }
            let pieces: Vec<_> = group.iter().map(|(_, extent)| &extent.piece).collect();
            let found = self.fetch(&pieces).await?;
            let mut data = BytesMut::new();
            for ((_, extent), units) in group.iter().zip(found) {
                let start = data.len();
                for unit in units {
                    data.extend_from_slice(&unit);
                }
                let skip = extent.piece.skip as usize;
                data.copy_within(start + skip..start + skip + extent.len as usize, start);
                data.truncate(start + extent.len as usize);
            }
            let start = group[0].0;
            let len = data.len() as u64;
            let new = self.stage(data.freeze()).await?;
            let op = Op::Repack {
                ino,
                old: group,
                new: new.into_iter().map(|extent| (start, extent)).collect(),
            };
            self.submit(op).await?;
            self.stats.repacked.fetch_add(len, Ordering::Relaxed);
            from = start + len;
        }
    }
}
