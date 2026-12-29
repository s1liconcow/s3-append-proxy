//! Shared object-store WAL. One conditional publication per shard group
//! commits payloads and receipts for all participating keys together.
mod maintenance;
mod read;
mod storage;

use super::{AppendReply, AppendService, Config, ProxyError};
use append_core::{digest_hex, validate_object_key, validate_request_id, Receipt};
use bytes::Bytes;

pub(crate) use read::View;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    ops::Range,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use storage::{Block, Contents, Root, Row, Storage, Version, MAX_BLOCK};
use tokio::{
    sync::{mpsc, oneshot, watch, Mutex, MutexGuard, RwLock, Semaphore},
    task::JoinHandle,
    time::{timeout, Instant},
};

#[derive(Clone, Debug)]
pub struct Options {
    pub shards: usize,
    pub flush: Duration,
    pub compact_after: usize,
    /// Small consecutive groups merge into one inline tail up to this size.
    /// Zero stores every group externally before its commit.
    pub inline_bytes: usize,
    /// Groups up to this size commit inside the root write. Their immutable
    /// blocks are written afterwards, and later roots then drop the payload.
    pub commit_bytes: usize,
    pub maintenance_interval: Duration,
    /// A nonzero horizon requires expected offsets to make stale retries safe.
    pub retain_records: usize,
}
impl Options {
    fn commit_limit(&self) -> usize {
        match self.inline_bytes {
            0 => 0,
            tail => tail.max(self.commit_bytes),
        }
    }
}
impl Default for Options {
    fn default() -> Self {
        Self {
            shards: 1,
            flush: Duration::from_millis(5),
            compact_after: 64,
            inline_bytes: 16 << 10,
            commit_bytes: 1 << 20,
            maintenance_interval: Duration::from_secs(5),
            retain_records: 0,
        }
    }
}

pub struct Wal {
    config: Config,
    groups: Vec<Group>,
}
struct Group {
    shard: Arc<Shard>,
    tx: mpsc::Sender<Job>,
}
struct Shard {
    storage: Storage,
    options: Options,
    index: Mutex<Option<Index>>,
    /// Held by whoever replaces the root, from planning until the index has it too.
    turn: Mutex<()>,
    /// The revision that was last sent from here. The index may not have it yet.
    publishing: AtomicU64,
    /// The outcome of the last commit is not known.
    doubt: AtomicBool,
    /// The version of the last root in `index`, for those who do not hold it.
    latest: std::sync::Mutex<Version>,
    /// Counts steps, to tell which began first.
    clock: AtomicU64,
    /// `index` has everything that was committed before this step.
    checked: AtomicU64,
    checks: Semaphore,
    readers: Arc<RwLock<()>>,
    notify: watch::Sender<()>,
    /// Root revision seen by the previous maintenance pass.
    idle_rev: AtomicU64,
}
#[derive(Default)]
struct Index {
    root: Root,
    version: Version,
    discarded: std::collections::HashSet<String>,
    objects: HashMap<String, Log>,
    /// Background copies of committed inline blocks, by digest. Losing this
    /// map is harmless because the root still holds every payload.
    spills: Spills,
}
type Spills = HashMap<String, JoinHandle<Result<(), ProxyError>>>;
#[derive(Default)]
struct Log {
    ids: HashMap<String, Arc<Record>>,
    rows: VecDeque<Arc<Record>>,
}
struct Record {
    row: Row,
    block: Arc<Block>,
    pos: u64,
}
pub(crate) async fn wait_for_commit(rx: oneshot::Receiver<Replies>, deadline: Duration) -> Replies {
    timeout(deadline, rx)
        .await
        .map_err(|_| ProxyError::Unavailable)?
        .map_err(|_| ProxyError::Unavailable)?
}
pub(crate) type Replies = Result<Vec<AppendReply>, ProxyError>;
struct Job {
    key: String,
    lines: Vec<Line>,
    reply: oneshot::Sender<Replies>,
}
pub(crate) struct Line {
    pub id: String,
    pub offset: Option<u64>,
    pub payload: Bytes,
    pub committed: Option<Receipt>,
}
impl Line {
    pub(crate) fn new(id: &str, payload: Bytes, offset: Option<u64>) -> Self {
        Self {
            id: id.to_owned(),
            payload,
            offset,
            committed: None,
        }
    }
}

impl Wal {
    pub async fn open(
        service: Arc<AppendService>,
        options: Options,
    ) -> Result<Arc<Self>, ProxyError> {
        if options.inline_bytes > 1 << 20
            || options.commit_bytes > 4 << 20
            || !(1..=32).contains(&options.shards)
            || options.flush > Duration::from_secs(1)
            || !(2..=4096).contains(&options.compact_after)
            || options.maintenance_interval.is_zero()
            || service.config.max_append_bytes > MAX_BLOCK
        {
            return Err(ProxyError::Invalid("invalid WAL configuration".into()));
        }
        // The archive cannot be reinterpreted with a different shard hash or
        // retention contract on restart, even when it is empty.
        let layout = format!("wal-v1:{}:{}", options.shards, options.retain_records);
        service
            .put_immutable("wal/v1/layout", layout.into())
            .await?;
        let mut groups = Vec::new();
        for number in 0..options.shards {
            let storage = Storage {
                service: service.clone(),
                prefix: format!("wal/v1/{number}"),
                headers: Arc::default(),
            };
            let shard = Arc::new(Shard {
                storage,
                options: options.clone(),
                index: Mutex::new(None),
                turn: Mutex::new(()),
                publishing: AtomicU64::new(0),
                doubt: AtomicBool::new(false),
                latest: Default::default(),
                clock: AtomicU64::new(1),
                checked: AtomicU64::new(0),
                checks: Semaphore::new(2),
                readers: Arc::default(),
                notify: watch::channel(()).0,
                idle_rev: AtomicU64::new(0),
            });
            shard.refresh(&mut *shard.index.lock().await).await?;
            let (tx, rx) = mpsc::channel(1024);
            tokio::spawn(shard.clone().worker(rx));
            tokio::spawn(maintenance::run(
                Arc::downgrade(&shard),
                options.maintenance_interval,
            ));
            groups.push(Group { shard, tx });
        }
        Ok(Arc::new(Self {
            config: service.config.clone(),
            groups,
        }))
    }
    pub(crate) fn compatible_archive(&self, shards: usize, config: &Config) -> bool {
        self.groups.len() == shards
            && self.groups[0].shard.options.retain_records == 0
            && self.config.prefix == config.prefix
    }
    fn group(&self, key: &str) -> &Group {
        &self.groups[crate::tier::shard_index(key, self.groups.len())]
    }
    pub(crate) fn config(&self) -> &Config {
        &self.config
    }
    pub fn router(self: Arc<Self>, bearer: Option<String>, max_inflight: usize) -> axum::Router {
        crate::object_routes(
            crate::Backend::Wal(self),
            bearer,
            max_inflight,
            false,
            false,
        )
    }
    pub(crate) fn subscribe(&self, key: &str) -> watch::Receiver<()> {
        self.group(key).shard.notify.subscribe()
    }
    pub async fn append(
        &self,
        key: &str,
        id: &str,
        payload: Bytes,
        offset: Option<u64>,
    ) -> Result<AppendReply, ProxyError> {
        self.submit(key, vec![Line::new(id, payload, offset)])
            .await?
            .pop()
            .ok_or(ProxyError::Corrupt)
    }
    pub(crate) async fn submit(&self, key: &str, lines: Vec<Line>) -> Replies {
        wait_for_commit(self.enqueue(key, lines)?, self.config.append_timeout).await
    }
    pub(crate) fn enqueue(
        &self,
        key: &str,
        lines: Vec<Line>,
    ) -> Result<oneshot::Receiver<Replies>, ProxyError> {
        validate_object_key(key).map_err(crate::core_error)?;
        let group = self.group(key);
        if lines.is_empty() || lines.len() > 1024 {
            return Err(ProxyError::TooLarge);
        }
        let mut len = 0;
        for line in &lines {
            validate_request_id(&line.id).map_err(crate::core_error)?;
            if line.payload.is_empty() {
                return Err(ProxyError::Invalid("empty record".into()));
            }
            len += line.payload.len();
            if line.payload.len() > self.config.max_append_bytes || len > MAX_BLOCK {
                return Err(ProxyError::TooLarge);
            }
            if group.shard.options.retain_records > 0 && line.offset.is_none() {
                return Err(ProxyError::Invalid(
                    "bounded retention requires Append-Offset".into(),
                ));
            }
        }
        let (reply, rx) = oneshot::channel();
        group
            .tx
            .try_send(Job {
                key: key.to_owned(),
                lines,
                reply,
            })
            .map_err(|_| ProxyError::Unavailable)?;
        Ok(rx)
    }
    pub async fn maintain(&self) -> Result<usize, ProxyError> {
        let mut deleted = 0;
        for group in &self.groups {
            deleted += group.shard.maintain().await?;
        }
        Ok(deleted)
    }
}

impl Index {
    // Repoint only the records being packed. Existing readers keep their
    // old Arcs. A move must never resurrect a trimmed receipt.
    fn relocate(
        &mut self,
        block: &Block,
        rows: impl IntoIterator<Item = Row>,
    ) -> Result<u64, ProxyError> {
        let mut pos = block.header_len;
        let block = Arc::new(block.clone());
        for row in rows {
            let log = self.objects.get_mut(&row.key).ok_or(ProxyError::Corrupt)?;
            let floor = log.rows.front().ok_or(ProxyError::Corrupt)?.row.generation;
            if row.generation < floor {
                self.discarded.insert(block.digest.clone());
                pos += row.length;
                continue;
            }
            let slot = log
                .rows
                .get_mut((row.generation - floor) as usize)
                .ok_or(ProxyError::Corrupt)?;
            if slot.row.receipt() != row.receipt()
                || slot.row.hash != row.hash
                || slot.row.expected != row.expected
            {
                return Err(ProxyError::Corrupt);
            }
            let record = Arc::new(Record {
                row,
                block: block.clone(),
                pos,
            });
            pos += record.row.length;
            log.ids.insert(record.row.id.clone(), record.clone());
            *slot = record;
        }
        Ok(pos)
    }

    fn add(
        &mut self,
        block: &Block,
        rows: impl IntoIterator<Item = Row>,
        retain: usize,
        mut pos: u64,
    ) -> Result<(), ProxyError> {
        let block = Arc::new(block.clone());
        for row in rows {
            let log = self.objects.entry(row.key.clone()).or_default();
            match log.rows.back() {
                Some(last)
                    if last.row.generation.checked_add(1) != Some(row.generation)
                        || last.row.offset + last.row.length != row.offset =>
                {
                    return Err(ProxyError::Corrupt)
                }
                None if retain == 0 && (row.generation != 1 || row.offset != 0) => {
                    return Err(ProxyError::Corrupt)
                }
                _ => {}
            }
            let record = Arc::new(Record {
                row,
                block: block.clone(),
                pos,
            });
            pos += record.row.length;
            if log
                .ids
                .insert(record.row.id.clone(), record.clone())
                .is_some()
            {
                return Err(ProxyError::Corrupt);
            }
            log.rows.push_back(record);
            if retain > 0 && log.rows.len() > retain {
                let expired = log.rows.pop_front().ok_or(ProxyError::Corrupt)?;
                log.ids.remove(&expired.row.id);
                self.discarded.insert(expired.block.digest.clone());
            }
        }
        Ok(())
    }
}

// A per-flush overlay keeps tentative appends invisible. Each submitted batch
// either joins the overlay intact or contributes no bytes at all.
#[derive(Default)]
struct Pending {
    rows: Contents,
    keys: HashMap<String, HashMap<String, usize>>,
    tails: HashMap<String, (u64, u64)>,
}
impl Pending {
    fn plan(&mut self, index: &Index, job: &Job) -> Replies {
        let key = &job.key;
        let log = index.objects.get(key);
        let (mut generation, mut offset) = self
            .tails
            .get(key)
            .copied()
            .or_else(|| {
                log?.rows
                    .back()
                    .map(|r| (r.row.generation, r.row.offset + r.row.length))
            })
            .unwrap_or_default();
        let mut local = HashMap::<&str, usize>::new();
        let mut rows = Contents::new();
        let mut replies = Vec::new();
        for line in &job.lines {
            let hash: [u8; 32] = Sha256::digest(&line.payload).into();
            let known = local
                .get(line.id.as_str())
                .map(|&i| &rows[i].0)
                .or_else(|| self.keys.get(key)?.get(&line.id).map(|&i| &self.rows[i].0))
                .or_else(|| log?.ids.get(&line.id).map(|r| &r.row));
            let replayed = known.is_some();
            let receipt = if let Some(old) = known {
                if old.hash != hash
                    || old.length != line.payload.len() as u64
                    || old.expected != line.offset
                {
                    return Err(crate::core_error(
                        append_core::AppendError::IdempotencyConflict,
                    ));
                }
                old.receipt()
            } else {
                if let Some(expected) = line.offset {
                    if expected != offset {
                        return Err(crate::core_error(
                            append_core::AppendError::OffsetConflict {
                                expected,
                                actual: offset,
                            },
                        ));
                    }
                }
                generation = generation.checked_add(1).ok_or(ProxyError::TooLarge)?;
                let row = Row {
                    key: key.clone(),
                    id: line.id.clone(),
                    generation,
                    offset,
                    expected: line.offset,
                    length: line.payload.len() as u64,
                    hash,
                };
                offset = offset.checked_add(row.length).ok_or(ProxyError::TooLarge)?;
                let receipt = row.receipt();
                local.insert(&line.id, rows.len());
                rows.push((row, line.payload.clone()));
                receipt
            };
            if line.committed.as_ref().is_some_and(|r| r != &receipt) {
                return Err(ProxyError::Corrupt);
            }
            replies.push(AppendReply { receipt, replayed });
        }
        self.tails.insert(key.clone(), (generation, offset));
        let ids = self.keys.entry(key.clone()).or_default();
        for item in rows {
            ids.insert(item.0.id.clone(), self.rows.len());
            self.rows.push(item);
        }
        Ok(replies)
    }
}

impl Shard {
    async fn refresh<'a>(&self, slot: &'a mut Option<Index>) -> Result<&'a mut Index, ProxyError> {
        let known = slot.as_ref().and_then(|c| c.version.as_ref());
        let since = self.tick();
        if let Some((root, version)) = self.storage.load(known).await? {
            self.apply(slot, root, version).await?;
        }
        self.checked.fetch_max(since, Ordering::Relaxed);
        slot.as_mut().ok_or(ProxyError::Corrupt)
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// The index with everything that was committed before this call. Readers who wait
    /// at the same time share a check, and none holds the index meanwhile.
    async fn fresh(&self) -> Result<MutexGuard<'_, Option<Index>>, ProxyError> {
        let since = self.tick();
        let fresh = || self.checked.load(Ordering::Relaxed) > since;
        let check_permit = self.checks.acquire().await;
        let mut check = None;
        if !fresh() {
            let since = self.tick();
            let known = self.latest.lock().unwrap().clone();
            check = Some((since, self.storage.load(known.as_ref()).await?));
        }
        let mut slot = self.index.lock().await;
        let loaded = check.as_ref().and_then(|(_, loaded)| loaded.as_ref());
        let rev = loaded.map_or(0, |(root, _)| root.rev);
        let behind = |slot: &Option<Index>| slot.as_ref().is_none_or(|i| i.root.rev < rev);
        if rev >= self.publishing.load(Ordering::Relaxed) && slot.is_some() && behind(&slot) {
            // Most likely this is what a commit here has just stored. It knows how the index
            // changes, which otherwise has to be made again.
            drop(slot);
            // Others can check meanwhile, and the root need not stay in memory.
            drop(check_permit);
            check = check.map(|(since, _)| (since, None));
            let _turn = self.turn.lock().await;
            slot = self.index.lock().await;
        }
        if slot.is_none() || (check.as_ref().is_some_and(|c| c.1.is_none()) && behind(&slot)) {
            // The check tells nothing without what it was compared with.
            self.refresh(&mut slot).await?;
        } else if let Some((since, loaded)) = check {
            if let Some((root, version)) = loaded {
                self.apply(&mut slot, root, version).await?;
            }
            self.checked.fetch_max(since, Ordering::Relaxed);
        }
        Ok(slot)
    }

    /// Move the index to a root, unless it is already there or further.
    async fn apply(
        &self,
        slot: &mut Option<Index>,
        root: Root,
        version: Version,
    ) -> Result<(), ProxyError> {
        if slot.as_ref().is_some_and(|c| {
            c.root.rev > root.rev || (c.root.rev == root.rev && c.version == version)
        }) {
            return Ok(());
        }
        let mut index = slot.take().unwrap_or_default();
        if !root.blocks.starts_with(&index.root.blocks) {
            index = Index::default();
        }
        // Another process may have moved a block we hold inline.
        for i in 0..index.root.blocks.len() {
            if !index.root.blocks[i].inline.is_empty() && root.blocks[i].inline.is_empty() {
                self.unload(&mut index, i).await?;
            }
        }
        let start = index.root.blocks.len();
        for chunk in root.blocks[start..].chunks(8) {
            let headers =
                futures::future::try_join_all(chunk.iter().map(|b| self.storage.header(b))).await?;
            for (block, rows) in chunk.iter().zip(headers) {
                index.add(block, rows, self.options.retain_records, block.header_len)?;
            }
        }
        index.root = root;
        index.version = version;
        self.install(slot, index);
        Ok(())
    }

    fn install(&self, slot: &mut Option<Index>, index: Index) {
        self.latest.lock().unwrap().clone_from(&index.version);
        *slot = Some(index);
    }

    /// Copy every inline block that can no longer grow to its own object.
    fn spill(&self, root: &Root, copies: &mut Spills) {
        let last = root.blocks.len().saturating_sub(1);
        let mut spills = HashMap::new();
        // Start copies in log order so a replayed schedule is deterministic.
        for (i, block) in root.blocks.iter().enumerate() {
            let growing = i == last && block.size <= self.options.inline_bytes as u64;
            if block.inline.is_empty() || growing {
                continue;
            }
            let task = copies.remove(&block.digest).unwrap_or_else(|| {
                let (storage, block) = (self.storage.clone(), block.clone());
                tokio::spawn(async move { storage.externalize(&block).await })
            });
            spills.insert(block.digest.clone(), task);
        }
        *copies = spills;
    }

    /// Drop inline payloads whose copies are durable. Wait for more copies,
    /// oldest first, only while the root holds over `room` inline bytes.
    async fn settle(&self, index: &mut Index, room: usize) -> Result<(), ProxyError> {
        let mut held: usize = index.root.blocks.iter().map(|b| b.inline.len()).sum();
        for i in 0..index.root.blocks.len() {
            let block = &index.root.blocks[i];
            let Some(task) = index.spills.get_mut(&block.digest) else {
                continue;
            };
            let required = held > room;
            if !required && !task.is_finished() {
                continue;
            }
            let result = task.await.unwrap_or(Err(ProxyError::Backend));
            index.spills.remove(&block.digest);
            match result {
                Ok(()) => {
                    held -= block.inline.len();
                    self.unload(index, i).await?;
                }
                Err(error) if required => return Err(error),
                // The payload stays in the root and the next spill retries.
                Err(error) => tracing::warn!(%error, "WAL block copy will retry"),
            }
        }
        Ok(())
    }

    /// Point a block's records at its external copy, releasing the payload.
    async fn unload(&self, index: &mut Index, i: usize) -> Result<(), ProxyError> {
        let mut block = index.root.blocks[i].clone();
        let rows = self.storage.header(&block).await?;
        block.inline = Bytes::new();
        index.relocate(&block, rows)?;
        index.root.blocks[i] = block;
        Ok(())
    }

    /// Publish a root that the index does not have yet.
    async fn replace(&self, root: &Root, old: Version) -> Result<Version, ProxyError> {
        // Without an answer, or when this is cut off, it may still be stored.
        self.doubt.store(true, Ordering::Relaxed);
        self.publishing.store(root.rev, Ordering::Relaxed);
        let version = self.storage.publish(root, old).await?;
        self.doubt.store(false, Ordering::Relaxed);
        Ok(version)
    }

    async fn attempt(&self, jobs: &[Job]) -> Result<Vec<Replies>, ProxyError> {
        let _turn = self.turn.lock().await;
        let mut guard = self.index.lock().await;
        if guard.is_none() || self.doubt.load(Ordering::Relaxed) {
            self.refresh(&mut guard).await?;
            self.doubt.store(false, Ordering::Relaxed);
        }
        let mut index = guard.as_mut().ok_or(ProxyError::Corrupt)?;
        let mut pending = Pending::default();
        let mut replies: Vec<_> = jobs.iter().map(|job| pending.plan(index, job)).collect();
        if pending.rows.is_empty() {
            // No CAS will validate this read-only result against other writers.
            index = self.refresh(&mut guard).await?;
            pending = Pending::default();
            replies = jobs.iter().map(|job| pending.plan(index, job)).collect();
            if pending.rows.is_empty() {
                return Ok(replies);
            }
        }
        let rev = index.root.rev.checked_add(1).ok_or(ProxyError::Full)?;
        // A group within the commit limit takes one CAS that carries its
        // payload. Larger ones need their immutable block to be durable first.
        let limit = self.options.commit_limit();
        let size = storage::encoded_len(&pending.rows)?;
        let external = size > limit;
        self.spill(&index.root, &mut index.spills);
        let room = if external { limit } else { limit - size };
        if let Err(error) = self.settle(index, room).await {
            *guard = None;
            return Err(error);
        }
        // Readers go on with the committed state until the next one is stored.
        let (mut root, version) = (index.root.clone(), index.version.clone());
        let mut spills = std::mem::take(&mut index.spills);
        drop(guard);
        // Extend a small tail while it stays small. An external block absorbs
        // it too. Otherwise the tail freezes and is copied after this commit.
        let small = self.options.inline_bytes;
        let mut rows = Vec::new();
        let mut replaced = None;
        if let Some(old) = root.blocks.last().filter(|b| !b.inline.is_empty()) {
            let tail = old.inline.len();
            if tail <= small && size + tail <= if external { MAX_BLOCK } else { small } {
                rows = self.storage.contents(old).await?;
                replaced = root.blocks.pop();
            }
        }
        let previous = rows.len();
        rows.append(&mut pending.rows);
        let block = self.storage.upload(rev, &rows, false, limit).await?;
        root.blocks.push(block.clone());
        root.rev = rev;
        // The copy races this commit. Until the root lists it, its revision
        // protects it from sweeps, like any block uploaded ahead of a commit.
        self.spill(&root, &mut spills);
        let since = self.tick();
        let version = self.replace(&root, version).await?;

        let mut guard = self.index.lock().await;
        if let Some(mut index) = guard.take_if(|index| index.root.rev < rev) {
            let mut rows = rows.into_iter().map(|r| r.0);
            let update = |index: &mut Index| {
                if let Some(old) = replaced {
                    index.discarded.remove(&old.digest);
                }
                let pos = index.relocate(&block, rows.by_ref().take(previous))?;
                index.add(&block, rows, self.options.retain_records, pos)
            };
            // The commit is stored whatever this finds. It is only read again then.
            match update(&mut index) {
                Ok(()) => {
                    (index.root, index.version) = (root, version);
                    index.spills = spills;
                    self.install(&mut guard, index);
                    self.checked.fetch_max(since, Ordering::Relaxed);
                }
                Err(error) => tracing::error!(%error, "WAL index will be read again"),
            }
        }
        drop(guard);
        self.notify.send_replace(());
        Ok(replies)
    }

    async fn commit(&self, jobs: &[Job]) -> Result<Vec<Replies>, ProxyError> {
        for i in 0..self.storage.service.config.max_attempts {
            match self.attempt(jobs).await {
                Err(ProxyError::Unavailable | ProxyError::Backend) => crate::backoff(i).await,
                other => return other,
            }
        }
        Err(ProxyError::Unavailable)
    }

    async fn worker(self: Arc<Self>, mut rx: mpsc::Receiver<Job>) {
        let mut carry = None;
        let mut tick = Instant::now();
        loop {
            let first = match carry.take() {
                Some(job) => job,
                None => match rx.recv().await {
                    Some(job) => job,
                    None => return,
                },
            };
            let mut jobs = Vec::new();
            let mut count = 0;
            let mut bytes = 0;
            let mut candidate = first;
            // Align to a periodic flush clock without generating idle PUTs.
            let period = self.options.flush;
            if !period.is_zero() && tick <= Instant::now() {
                let remainder = tick.elapsed().as_nanos() % period.as_nanos();
                tick = Instant::now() + period - Duration::from_nanos(remainder as u64);
            }
            loop {
                count += candidate.lines.len();
                bytes += candidate
                    .lines
                    .iter()
                    .map(|l| l.payload.len())
                    .sum::<usize>();
                if !jobs.is_empty() && (count > 4096 || bytes > MAX_BLOCK) {
                    carry = Some(candidate);
                    break;
                }
                jobs.push(candidate);
                if count >= 4096 || bytes >= MAX_BLOCK {
                    break;
                }
                match rx.try_recv() {
                    Ok(job) => candidate = job,
                    Err(_) => match tokio::time::timeout_at(tick, rx.recv()).await {
                        Ok(Some(job)) => candidate = job,
                        _ => break,
                    },
                }
            }
            let result = timeout(
                self.storage.service.config.append_timeout,
                self.commit(&jobs),
            )
            .await;
            match result {
                Ok(Ok(replies)) => {
                    for (job, reply) in jobs.into_iter().zip(replies) {
                        let _ = job.reply.send(reply);
                    }
                }
                other => {
                    let error = match other {
                        Ok(Err(error)) => error,
                        _ => ProxyError::Unavailable,
                    };
                    for job in jobs {
                        let _ = job.reply.send(Err(error.clone()));
                    }
                }
            }
        }
    }
}
