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
    sync::Arc,
    time::Duration,
};
use storage::{Block, Contents, Root, Row, Storage, Version, MAX_BLOCK};
use tokio::{
    sync::{mpsc, oneshot, watch, Mutex, RwLock},
    time::{timeout, Instant},
};

#[derive(Clone, Debug)]
pub struct Options {
    pub shards: usize,
    pub flush: Duration,
    pub compact_after: usize,
    pub inline_bytes: usize,
    pub maintenance_interval: Duration,
    /// A nonzero horizon requires expected offsets to make stale retries safe.
    pub retain_records: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            shards: 1,
            flush: Duration::from_millis(5),
            compact_after: 64,
            inline_bytes: 16 << 10,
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
    readers: Arc<RwLock<()>>,
    notify: watch::Sender<()>,
}
#[derive(Default)]
struct Index {
    root: Root,
    version: Version,
    discarded: std::collections::HashSet<String>,
    objects: HashMap<String, Log>,
}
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
            };
            let shard = Arc::new(Shard {
                storage,
                options: options.clone(),
                index: Mutex::new(None),
                readers: Arc::default(),
                notify: watch::channel(()).0,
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
        let (root, version) = self.storage.load().await?;
        if slot
            .as_ref()
            .is_some_and(|c| c.root.rev == root.rev && c.version == version)
        {
            return Ok(slot.as_mut().unwrap());
        }
        let mut index = slot.take().unwrap_or_default();
        if !root.blocks.starts_with(&index.root.blocks) {
            index = Index::default();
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
        Ok(slot.insert(index))
    }

    async fn attempt(&self, jobs: &[Job]) -> Result<Vec<Replies>, ProxyError> {
        let mut guard = self.index.lock().await;
        if guard.is_none() {
            self.refresh(&mut guard).await?;
        }
        let mut index = guard.take().ok_or(ProxyError::Corrupt)?;
        let mut pending = Pending::default();
        let mut replies: Vec<_> = jobs.iter().map(|job| pending.plan(&index, job)).collect();
        if pending.rows.is_empty() {
            // No CAS will validate this read-only result against other writers.
            *guard = Some(index);
            let latest = self.refresh(&mut guard).await?;
            pending = Pending::default();
            replies = jobs.iter().map(|job| pending.plan(latest, job)).collect();
            if pending.rows.is_empty() {
                return Ok(replies);
            }
            index = guard.take().ok_or(ProxyError::Corrupt)?;
        }
        let rev = index.root.rev.checked_add(1).ok_or(ProxyError::Full)?;
        // Small groups take one CAS. Once the hot suffix crosses the
        // budget, freeze it and the new writes in one immutable block.
        let mut rows = Vec::new();
        if let Some(old) = index.root.blocks.last().filter(|b| !b.inline.is_empty()) {
            let size: usize = pending.rows.iter().map(|r| r.1.len()).sum();
            if size + old.inline.len() <= MAX_BLOCK {
                rows = self.storage.contents(old).await?;
                index.discarded.remove(&old.digest);
                index.root.blocks.pop();
            }
        }
        let previous = rows.len();
        rows.append(&mut pending.rows);
        let block = self
            .storage
            .upload(rev, &rows, false, self.options.inline_bytes)
            .await?;
        let mut iter = rows.into_iter().map(|r| r.0);
        let pos = index.relocate(&block, iter.by_ref().take(previous))?;
        index.add(&block, iter, self.options.retain_records, pos)?;
        index.root.blocks.push(block);
        index.root.rev = rev;
        index.version = self.storage.publish(&index.root, index.version).await?;
        *guard = Some(index);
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
