//! What all connections of a process to one database share: the latest state, the cache,
//! and the order in which transactions commit.
//!
//! A transaction names the blocks it has read and written, and the state it began with.
//! It is accepted if nothing accepted since then changed those blocks, so it could as
//! well have run after everything before it. What is accepted while a commit is being
//! stored goes into the next one together.
//!
//! The journal alone decides what is committed: every commit is appended at the exact
//! position that its writer has read up to. Other processes can commit to the journal
//! too. Then the accepted transactions are checked against what those have changed.
//!
//! A [coordinator](crate::serve) does the same for the connections of many processes.
//! Its lease in the journal keeps others from committing directly meanwhile. So it can
//! tell what the latest state is without asking the append service.
use crate::{
    hlc,
    journal::{
        blocks, load, next, publish, At, Conflict, Frame, Gone, Header, Lease, State, BLOCK, PAGE,
    },
    map::Blocks,
    remote::{Refusal, Remote},
    store::Store,
    upkeep,
    vfs::Options,
};
use anyhow::{bail, ensure, Result};
use bytes::Bytes;
use s3_proxy_client::append::AppendClient;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::{
    sync::{oneshot, Notify, OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
    time::{sleep, timeout},
};

/// Largest payload that is stored in the journal with its commit.
const INLINE: usize = 256 * 1024;
/// Commits and bytes after which maintenance starts.
const COMMITS: u64 = 1024;
const BYTES: u64 = 64 * 1024 * 1024;
/// Transactions go into one commit up to about this many blocks.
const GROUP: usize = 4096;
/// Largest number of unstored blocks that a transaction may start from.
const SPECULATE: usize = 1024;
/// Recent commits kept for others who follow.
const RING: usize = 4096;
const RING_BYTES: usize = 32 * 1024 * 1024;
/// Writers take turns for this long after two of them were in each other's way.
const HOT: Duration = Duration::from_secs(2);
/// A writer waits no longer than this for its turn.
pub const TURN: Duration = Duration::from_secs(5);
/// Time before a coordinator that did not answer is asked again.
const REST: Duration = Duration::from_secs(5);
/// Hosts' clocks may differ by this much before an old lease is mistaken.
const SKEW: u64 = 60_000;

/// The parts of the first page's header that every commit changes, and those that
/// describe the size and the free pages.
const COUNTER: std::ops::Range<usize> = 24..28;
const PAGES: std::ops::Range<usize> = 28..40;
const STAMP: std::ops::Range<usize> = 92..100;

/// Which of the shared parts of the first block differ: (pages, anything else).
pub fn compare(old: &[u8], new: &[u8]) -> (bool, bool) {
    let same = |range: std::ops::Range<usize>| old[range.clone()] == new[range];
    let rest = same(0..COUNTER.start) && same(PAGES.end..STAMP.start) && same(STAMP.end..BLOCK);
    (!same(PAGES), !rest)
}

/// The state that a transaction began with.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Base {
    pub seq: u64,
    /// It also saw accepted transactions that were not stored yet: those up to the second
    /// number. The first changes when such transactions are dropped.
    pub accepted: Option<(u64, u64)>,
}

#[derive(Clone)]
pub struct Txn {
    pub id: String,
    pub base: Base,
    pub reads: Blocks,
    /// It changed the size or the free pages.
    pub pages: bool,
    pub size: u64,
    pub writes: BTreeMap<u32, Bytes>,
    /// It changed the first block in other ways than `pages` and the counter.
    pub rest: bool,
}

#[derive(Clone, Debug)]
pub enum Outcome {
    Stored {
        /// Its contents are missing if a coordinator stored it with other transactions.
        frame: Arc<Frame>,
        /// The commit has only this transaction, and follows the state it began with.
        alone: bool,
    },
    /// Not stored. Something that it read has changed.
    Conflict,
    /// Not stored. Another process coordinates the database now.
    Moved,
    /// It may or may not be stored.
    Unknown(String),
}

struct Pending {
    txn: Txn,
    /// The number of the last transaction accepted before its state.
    base: u64,
    order: u64,
    reply: oneshot::Sender<Outcome>,
}

struct Held {
    lease: Lease,
    until: Instant,
}

pub struct Tip {
    /// After everything that is known to be stored.
    pub state: Arc<State>,
    /// When a check began that found nothing newer.
    checked: Option<Instant>,
    /// Counts everything that changed the contents, stored or not.
    order: u64,
    /// Which of these each recent position contains.
    orders: VecDeque<(u64, u64)>,
    /// The last that changed each block, the size or free pages, or the rest of block 0.
    last: HashMap<u32, u64>,
    pages: u64,
    rest: u64,
    /// The first block of `state`, if known.
    first: Option<Bytes>,
    /// Accepted but not known to be stored, and what they wrote.
    pending: VecDeque<Pending>,
    overlay: HashMap<u32, (u64, Bytes)>,
    epoch: u64,
    /// The last that was stored of each epoch.
    epochs: VecDeque<(u64, u64)>,
    publishing: bool,
    renew: bool,
    pub ring: VecDeque<Arc<Frame>>,
    ring_bytes: usize,
    hot: Option<Instant>,
    held: Option<Held>,
    /// When this process learned of the present lease.
    leased: Instant,
    /// Position and bytes stored since the last maintenance.
    kept: u64,
    written: u64,
    upkeep: Option<JoinHandle<()>>,
}

impl Tip {
    fn new(state: State) -> Self {
        let recent = state.objects.iter().filter(|o| o.born >= state.checkpoint);
        Self {
            written: recent.map(|object| u64::from(object.length)).sum(),
            kept: state.checkpoint,
            orders: [(state.seq, 0)].into(),
            first: (state.size == 0).then(zeros),
            state: Arc::new(state),
            checked: None,
            order: 0,
            last: HashMap::new(),
            pages: 0,
            rest: 0,
            pending: VecDeque::new(),
            overlay: HashMap::new(),
            epoch: 0,
            epochs: VecDeque::new(),
            publishing: false,
            renew: false,
            ring: VecDeque::new(),
            ring_bytes: 0,
            hot: None,
            held: None,
            leased: Instant::now(),
            upkeep: None,
        }
    }

    /// The number of the last transaction that a state contains, if it is recent enough.
    fn contained(&self, base: &Base) -> Option<u64> {
        if let Some((epoch, order)) = base.accepted {
            return (epoch == self.epoch).then_some(order);
        }
        let found = self.orders.iter().rfind(|(seq, _)| *seq == base.seq);
        found.map(|&(_, order)| order)
    }

    fn stored(&self) -> u64 {
        self.orders.back().map_or(0, |&(_, order)| order)
    }

    fn note(&mut self, order: u64) {
        self.orders.push_back((self.state.seq, order));
        if self.orders.len() > 100_000 {
            self.orders.pop_front();
        }
    }

    fn conflicts(&self, txn: &Txn, base: u64) -> bool {
        let newer = |block: u32| block > 0 && self.last.get(&block).is_some_and(|&o| o > base);
        self.rest > base
            || (txn.pages && self.pages > base)
            || txn.writes.keys().any(|&block| newer(block))
            || txn.reads.iter().any(newer)
    }

    /// Append a transaction to those waiting to be stored. Nothing it read has changed.
    fn place(&mut self, mut txn: Txn, base: u64, reply: oneshot::Sender<Outcome>) {
        let current = self.overlay.get(&0).map(|(_, bytes)| bytes);
        let current = current.or(self.first.as_ref()).cloned();
        if let (Some(mine), Some(theirs)) = (txn.writes.get_mut(&0), current) {
            if self.last.get(&0).is_some_and(|&order| order > base) {
                let mut merged = mine.to_vec();
                if !txn.pages {
                    merged[PAGES].copy_from_slice(&theirs[PAGES]);
                }
                // SQLite tells by the counter that its cached pages are old.
                let counter = theirs[COUNTER].try_into().expect("four bytes");
                let counter = u32::from_be_bytes(counter).wrapping_add(1).to_be_bytes();
                merged[COUNTER].copy_from_slice(&counter);
                merged[STAMP.start..STAMP.start + 4].copy_from_slice(&counter);
                *mine = merged.into();
            }
        }
        if !txn.pages {
            txn.size = self.size();
        }
        self.order += 1;
        let order = self.order;
        for (&block, bytes) in &txn.writes {
            self.last.insert(block, order);
            self.overlay.insert(block, (order, bytes.clone()));
        }
        if txn.pages {
            self.pages = order;
        }
        if txn.rest {
            self.rest = order;
        }
        self.pending.push_back(Pending {
            txn,
            base,
            order,
            reply,
        });
    }

    /// The size after everything accepted.
    fn size(&self) -> u64 {
        let last = self.pending.back();
        last.map_or(self.state.size, |pending| pending.txn.size)
    }

    /// Whether any accepted transaction makes the volume shorter.
    fn shrinks(&self) -> bool {
        let sizes = self.pending.iter().map(|p| p.txn.size);
        let mut size = self.state.size;
        sizes
            .into_iter()
            .any(|next| next < std::mem::replace(&mut size, next))
    }

    /// Give up everything that is not stored.
    fn drop_pending(&mut self, outcome: impl Fn() -> Outcome) {
        for pending in std::mem::take(&mut self.pending) {
            let _ = pending.reply.send(outcome());
        }
        self.end_epoch();
        self.order += 1;
        self.note(self.order);
    }

    fn end_epoch(&mut self) {
        self.overlay.clear();
        self.epochs.push_back((self.epoch, self.stored()));
        self.epoch += 1;
        if self.epochs.len() > 1000 {
            self.epochs.pop_front();
        }
    }

    fn heat(&mut self) {
        self.hot = Some(Instant::now() + HOT);
    }

    /// For how much longer writers take turns.
    pub fn heated(&self) -> Duration {
        let left = |until: Instant| until.saturating_duration_since(Instant::now());
        self.hot.map_or(Duration::ZERO, left)
    }

    /// The lease of another process.
    fn foreign(&self) -> Option<&Lease> {
        let own = self.held.as_ref().map(|held| &held.lease.term);
        let lease = self.state.lease.as_ref().map(|(lease, _)| lease);
        lease.filter(|lease| Some(&lease.term) != own)
    }

    fn find(&self, id: &str) -> Option<Arc<Frame>> {
        let mut frames = self.ring.iter().rev();
        frames
            .find(|f| f.header.ids.iter().any(|i| i == id))
            .cloned()
    }
}

fn zeros() -> Bytes {
    Bytes::from_static(&[0; BLOCK])
}

/// The right to be the only one whose transactions are accepted, until it is dropped.
pub enum Turn {
    Here(#[allow(dead_code)] OwnedSemaphorePermit),
    Away(crate::remote::Turn),
}

/// What a transaction reads.
#[derive(Clone)]
pub struct Snapshot {
    pub state: Arc<State>,
    pub base: Base,
    /// Newer contents of some blocks, from transactions that are not stored yet.
    pub layer: Arc<BTreeMap<u32, Bytes>>,
    pub size: u64,
}

pub struct Hub {
    pub name: String,
    pub store: Store,
    options: Options,
    tip: Mutex<Tip>,
    check: tokio::sync::Mutex<()>,
    /// Held for each commit, so that maintenance gets its turn too.
    gate: Arc<tokio::sync::Mutex<()>>,
    turns: Arc<Semaphore>,
    /// Something was stored or dropped, or a lease has changed.
    progress: Notify,
    remote: Mutex<Option<(String, Arc<Remote>)>>,
    /// The term of a coordinator that did not answer, and when to try again.
    silent: Mutex<Option<(String, Instant)>>,
}

impl Hub {
    pub async fn open(client: &AppendClient, name: &str, options: &Options) -> Result<Arc<Self>> {
        let store = Store::new(client, name, options.cache);
        let started = Instant::now();
        let state = load(client, &store.base, At::Latest).await?;
        ensure!(!state.deleted, "this database was deleted");
        let mut tip = Tip::new(state);
        tip.checked = Some(started);
        Ok(Arc::new(Self {
            name: name.to_owned(),
            store,
            options: options.clone(),
            tip: Mutex::new(tip),
            check: Default::default(),
            gate: Default::default(),
            turns: Arc::new(Semaphore::new(1)),
            progress: Notify::new(),
            remote: Mutex::default(),
            silent: Mutex::default(),
        }))
    }

    pub fn tip(&self) -> MutexGuard<'_, Tip> {
        self.tip.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until something about the tip gives a result.
    async fn until<T>(&self, mut check: impl FnMut(&mut Tip) -> Option<T>) -> T {
        loop {
            let progress = self.progress.notified();
            if let Some(result) = check(&mut self.tip()) {
                return result;
            }
            progress.await;
        }
    }

    /// The coordinator to ask, unless this is the coordinator or there is none.
    fn remote(&self) -> Result<Option<Arc<Remote>>> {
        let Some(lease) = self.tip().foreign().cloned() else {
            return Ok(None);
        };
        let mut remote = self.remote.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, remote)) = remote.as_ref().filter(|(term, _)| *term == lease.term) {
            return Ok(Some(remote.clone()));
        }
        let new = Arc::new(Remote::new(&self.store.client, &self.name, &lease)?);
        *remote = Some((lease.term, new.clone()));
        Ok(Some(new))
    }

    /// Like `remote`, but not one that did not answer just now.
    fn answering(&self) -> Option<Arc<Remote>> {
        let remote = self.remote().ok()??;
        let silent = self.silent.lock().unwrap_or_else(PoisonError::into_inner);
        let silent = silent.as_ref();
        silent
            .is_none_or(|(term, until)| *term != remote.term || Instant::now() > *until)
            .then_some(remote)
    }

    fn silence(&self, remote: &Remote) {
        let mut silent = self.silent.lock().unwrap_or_else(PoisonError::into_inner);
        *silent = Some((remote.term.clone(), Instant::now() + REST));
    }

    /// Move the tip over a commit, unless it is there already.
    pub fn advance(&self, frame: Arc<Frame>) {
        self.step(&mut self.tip(), frame, None);
        self.progress.notify_waiters();
    }

    fn step(&self, tip: &mut Tip, frame: Arc<Frame>, contents: Option<&BTreeMap<u32, Bytes>>) {
        let header = &frame.header;
        if header.seq != tip.state.seq {
            return;
        }
        let known = contents.is_none().then(|| frame.blocks()).flatten();
        let contents = contents.or(known.as_ref());
        let size = tip.state.size;
        let state = Arc::make_mut(&mut tip.state);
        state.apply(&self.store.base, header, frame.head, frame.bytes.len());
        hlc::observe(state.hlc);
        if let Some(contents) = contents {
            self.store.insert(&tip.state, contents);
        }
        let separate = header.runs.iter().filter(|_| header.data.is_some());
        let separate = separate.map(|run| run.1 as usize * BLOCK).sum::<usize>();
        tip.written += (frame.bytes.len() + separate) as u64;
        tip.ring_bytes += frame.bytes.len();
        tip.ring.push_back(frame.clone());
        while tip.ring.len() > RING || (tip.ring_bytes > RING_BYTES && tip.ring.len() > 1) {
            tip.ring_bytes -= tip.ring.pop_front().map_or(0, |frame| frame.bytes.len());
        }
        let front = tip.pending.front().map(|pending| &pending.txn.id);
        if front.is_some() && front == header.ids.first() {
            let count = header.ids.len();
            let mut order = tip.stored();
            for pending in tip.pending.drain(..count.min(tip.pending.len())) {
                if let Some(first) = pending.txn.writes.get(&0) {
                    tip.first = Some(first.clone());
                }
                let alone = count == 1 && pending.base + 1 == pending.order;
                order = pending.order;
                let frame = frame.clone();
                let _ = pending.reply.send(Outcome::Stored { frame, alone });
            }
            tip.overlay.retain(|_, (written, _)| *written > order);
            tip.note(order);
        } else if header.upkeep {
            tip.note(tip.stored());
        } else {
            self.foreign_change(tip, header, size, contents);
        }
        if header.lease.is_some() {
            tip.leased = Instant::now();
            let lost = tip
                .held
                .take_if(|held| Some(&held.lease) != header.lease.as_ref());
            if lost.is_some() {
                // Whoever took over counts on nothing being stored from here any more.
                tip.drop_pending(|| Outcome::Moved);
            }
        }
        // Others would not see what this process accepted for another coordinator.
        if tip.foreign().is_some() && !tip.pending.is_empty() {
            tip.drop_pending(|| Outcome::Moved);
        }
    }

    /// Another process has changed the contents.
    fn foreign_change(
        &self,
        tip: &mut Tip,
        header: &Header,
        size: u64,
        contents: Option<&BTreeMap<u32, Bytes>>,
    ) {
        let (before, stored) = (tip.order, tip.stored());
        tip.order += 1;
        let order = tip.order;
        let blocks = header.runs.iter().flat_map(|&(at, n)| at..at + n);
        tip.last.extend(blocks.map(|block| (block, order)));
        let (mut pages, mut rest) = (header.size != size, header.deleted);
        if header.runs.first().is_some_and(|run| run.0 == 0) {
            let new = contents.and_then(|contents| contents.get(&0)).cloned();
            let changed = match (&tip.first, &new) {
                (Some(old), Some(new)) => compare(old, new),
                _ => (true, true),
            };
            (pages, rest) = (pages | changed.0, rest | changed.1);
            tip.first = new;
        }
        if pages {
            tip.pages = order;
        }
        if rest {
            tip.rest = order;
        }
        let pending = std::mem::take(&mut tip.pending);
        tip.end_epoch();
        tip.note(order);
        for pending in pending {
            if tip.held.is_some() {
                // This was not supposed to happen during the lease.
                let _ = pending.reply.send(Outcome::Moved);
            } else if pending.base > stored || tip.conflicts(&pending.txn, before) {
                // It has read something of a transaction that may be refused itself, or
                // something that has changed.
                tip.heat();
                let _ = pending.reply.send(Outcome::Conflict);
            } else {
                // What it took from the first block of others must be taken again.
                tip.place(pending.txn, 0, pending.reply);
            }
        }
    }

    /// Read the journal to its end.
    pub async fn refresh(&self) -> Result<()> {
        loop {
            let (seq, offset) = {
                let state = &self.tip().state;
                (state.seq, state.offset)
            };
            match next(&self.store.client, &self.store.base, seq, offset).await {
                Ok(frames) => {
                    let last = frames.last().map(|frame| frame.header.seq + 1);
                    let mut tip = self.tip();
                    for frame in frames {
                        self.step(&mut tip, Arc::new(frame), None);
                    }
                    drop(tip);
                    self.progress.notify_waiters();
                    if last.is_none_or(|seq| !seq.is_multiple_of(PAGE)) {
                        return Ok(());
                    }
                }
                Err(error) if error.is::<Gone>() => {
                    // Maintenance has removed what follows.
                    let state = load(&self.store.client, &self.store.base, At::Latest).await?;
                    let mut tip = self.tip();
                    if state.seq > tip.state.seq {
                        tip.drop_pending(|| Outcome::Unknown("the history was removed".into()));
                        let (order, upkeep) = (tip.order, tip.upkeep.take());
                        let (epoch, publishing) = (tip.epoch, tip.publishing);
                        let held = tip.held.take();
                        *tip = Tip::new(state);
                        (tip.epoch, tip.publishing, tip.upkeep) = (epoch, publishing, upkeep);
                        // Whoever still has an older state cannot be checked.
                        (tip.order, tip.rest) = (order, order);
                        (tip.orders, tip.held) = ([(tip.state.seq, order)].into(), held);
                        if tip.foreign().is_some() || tip.state.lease.is_none() {
                            tip.held = None;
                        }
                    }
                    drop(tip);
                    self.progress.notify_waiters();
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Make sure that the tip has everything that was stored before `since`.
    pub async fn sync(self: &Arc<Self>, since: Instant) -> Result<()> {
        let fresh = |tip: &Tip| tip.checked.is_some_and(|checked| checked >= since);
        let deleted = |tip: &Tip| ensure_exists(&tip.state);
        if fresh(&self.tip()) {
            return deleted(&self.tip());
        }
        // Everybody who waits here is served by the next check.
        let _one = self.check.lock().await;
        if fresh(&self.tip()) {
            return deleted(&self.tip());
        }
        let started = Instant::now();
        let held = self.tip().held.is_some();
        let mut done = held && self.hold().await.is_ok();
        if let (false, Some(remote)) = (done, self.answering()) {
            let after = self.tip().state.seq;
            match remote.view(after, None).await {
                Ok(view) => {
                    self.learn(&view.frames, view.hot);
                    done = view.seq <= self.tip().state.seq;
                }
                Err(Refusal::Silent(_)) => self.silence(&remote),
                Err(_) => {}
            }
        }
        if !done {
            // The journal is always right, and only slower to ask.
            self.refresh().await?;
        }
        let mut tip = self.tip();
        tip.checked = tip.checked.max(Some(started));
        deleted(&tip)
    }

    fn learn(&self, frames: &[Arc<Frame>], hot: Duration) {
        let mut tip = self.tip();
        for frame in frames {
            self.step(&mut tip, frame.clone(), None);
        }
        if !hot.is_zero() {
            tip.hot = tip.hot.max(Some(Instant::now() + hot));
        }
        drop(tip);
        self.progress.notify_waiters();
    }

    /// The latest stored state. The first who asks after a while has to `sync`.
    pub fn snapshot(&self) -> Snapshot {
        let state = self.tip().state.clone();
        Snapshot {
            base: Base {
                seq: state.seq,
                accepted: None,
            },
            size: state.size,
            layer: Arc::default(),
            state,
        }
    }

    /// Everything accepted so far, for the one whose turn it is.
    pub async fn speculate(self: &Arc<Self>, turn: &Turn) -> Result<Snapshot> {
        if let Turn::Away(turn) = turn {
            let mut state = self.tip().state.clone();
            let view = turn.remote.view(state.seq, Some(&turn.id)).await?;
            self.learn(&view.frames, view.hot);
            // Others move the tip, so follow to exactly the state that was sent.
            let own = Arc::make_mut(&mut state);
            for frame in &view.frames {
                ensure!(frame.header.seq == own.seq, "commits out of order");
                let base = &self.store.base;
                own.apply(base, &frame.header, frame.head, frame.bytes.len());
            }
            ensure!(own.seq == view.seq, "the coordinator is behind");
            ensure_exists(own)?;
            return Ok(Snapshot {
                state,
                base: Base {
                    seq: view.seq,
                    accepted: view.accepted,
                },
                layer: Arc::new(view.layer),
                size: view.size,
            });
        }
        self.sync(Instant::now()).await?;
        let snapshot = self.until(|tip| {
            if tip.overlay.len() > SPECULATE || tip.shrinks() {
                return None;
            }
            let layer = tip.overlay.iter();
            let layer = layer.map(|(&block, (_, bytes))| (block, bytes.clone()));
            Some(Snapshot {
                state: tip.state.clone(),
                base: Base {
                    seq: tip.state.seq,
                    accepted: Some((tip.epoch, tip.order)),
                },
                layer: Arc::new(layer.collect()),
                size: tip.size(),
            })
        });
        Ok(snapshot.await)
    }

    /// Wait for a turn. Also tells whether nothing was accepted since `base`.
    pub async fn turn(self: &Arc<Self>, base: &Base) -> Option<(Turn, bool)> {
        if let Some(remote) = self.answering() {
            match crate::remote::Turn::take(&remote, base).await {
                Ok((turn, current)) => return Some((Turn::Away(turn), current)),
                Err(Refusal::Silent(_)) => self.silence(&remote),
                Err(Refusal::Busy) => return None,
                Err(_) => {}
            }
            // Nobody can give a turn before the lease is over. Commit will see to it.
            return None;
        }
        let waiting = self.turns.available_permits() == 0;
        let turn = timeout(TURN, self.turns.clone().acquire_owned()).await;
        let turn = turn.ok()?.ok()?;
        let mut tip = self.tip();
        if waiting {
            tip.heat();
        }
        let current = tip.contained(base) == Some(tip.order);
        Some((Turn::Here(turn), current))
    }

    /// Wait until what a transaction saw is stored. Fails if that will never happen.
    pub async fn settle(&self, turn: Option<&Turn>, base: &Base) -> Result<()> {
        let Some((epoch, order)) = base.accepted else {
            return Ok(());
        };
        if let Some(Turn::Away(turn)) = turn {
            return Ok(turn.remote.settle(epoch, order).await?);
        }
        let stored = self.until(|tip| {
            if tip.epoch == epoch {
                return (tip.stored() >= order).then_some(true);
            }
            let ended = tip.epochs.iter().find(|(ended, _)| *ended == epoch);
            Some(ended.is_some_and(|&(_, stored)| stored >= order))
        });
        ensure!(stored.await, "what a transaction has read was never stored");
        Ok(())
    }

    /// Store a transaction.
    pub async fn commit(self: &Arc<Self>, txn: Txn, mut turn: Option<Turn>) -> Outcome {
        let unknown = |error: anyhow::Error| Outcome::Unknown(format!("{error:#}"));
        loop {
            let remote = match self.remote() {
                Ok(remote) => remote,
                Err(error) => return unknown(error),
            };
            let outcome = if let Some(remote) = remote {
                let id = match turn.take() {
                    Some(Turn::Away(turn)) => Some(turn),
                    _ => None,
                };
                match remote.commit(&txn, id).await {
                    Ok((outcome, hot)) => {
                        let frames = match &outcome {
                            Outcome::Stored { frame, alone: true } => std::slice::from_ref(frame),
                            _ => &[],
                        };
                        self.learn(frames, hot);
                        outcome
                    }
                    Err(refusal @ (Refusal::Silent(_) | Refusal::Moved)) => {
                        if matches!(refusal, Refusal::Moved) {
                            if let Err(error) = self.refresh().await {
                                return unknown(error);
                            }
                            let lease = self.tip().foreign().cloned();
                            if lease.is_none_or(|lease| lease.term != remote.term) {
                                continue;
                            }
                        }
                        self.silence(&remote);
                        match self.take_over(Some(&txn)).await {
                            Ok(Some(frame)) => {
                                return Outcome::Stored {
                                    frame,
                                    alone: false,
                                }
                            }
                            Ok(None) => Outcome::Moved,
                            Err(error) => return unknown(error),
                        }
                    }
                    Err(error) => return unknown(error.into()),
                }
            } else {
                self.accept(txn.clone(), turn.take(), None).await
            };
            if !matches!(outcome, Outcome::Moved) || self.tip().held.is_some() {
                return outcome;
            }
            // It was not stored, and nobody else will store it now.
            if txn.base.accepted.is_some() {
                return Outcome::Conflict;
            }
            if let Err(error) = self.refresh().await {
                return unknown(error);
            }
        }
    }

    /// Accept a transaction here, and wait until it is stored. With a term, only under
    /// that lease.
    pub async fn accept(
        self: &Arc<Self>,
        txn: Txn,
        turn: Option<Turn>,
        term: Option<&str>,
    ) -> Outcome {
        let turn = match turn {
            Some(Turn::Here(turn)) => Some(turn),
            // A writer that keeps its turn for longer has to take its chances.
            _ => match timeout(TURN, self.turns.clone().acquire_owned()).await {
                Ok(turn) => turn.ok(),
                Err(_) => None,
            },
        };
        let result = loop {
            let missing = {
                let mut tip = self.tip();
                let held = tip.held.as_ref().map(|held| &*held.lease.term);
                if tip.foreign().is_some() || (term.is_some() && term != held) {
                    return Outcome::Moved;
                }
                let first = tip.first.is_some() || tip.overlay.contains_key(&0);
                if first {
                    let base = tip.contained(&txn.base);
                    let Some(base) = base.filter(|&base| !tip.conflicts(&txn, base)) else {
                        tip.heat();
                        return Outcome::Conflict;
                    };
                    let (reply, result) = oneshot::channel();
                    tip.place(txn, base, reply);
                    self.kick(&mut tip);
                    break result;
                }
                tip.state.clone()
            };
            let mut first = vec![0; BLOCK];
            let piece = crate::store::Piece {
                source: 0,
                target: 0,
                length: BLOCK,
            };
            if let Err(error) = self
                .store
                .read(&missing, vec![(0, piece)], &mut first)
                .await
            {
                eprintln!("append-sqlite: {error:#}");
                return Outcome::Conflict;
            }
            let mut tip = self.tip();
            if tip.state.seq == missing.seq {
                tip.first = Some(first.into());
            }
        };
        // The next writer can start from this transaction while it is being stored.
        drop(turn);
        let result = result.await;
        result.unwrap_or_else(|_| Outcome::Unknown("the writer stopped".into()))
    }

    fn kick(self: &Arc<Self>, tip: &mut Tip) {
        if !std::mem::replace(&mut tip.publishing, true) {
            tokio::spawn(self.clone().publish());
        }
    }

    /// Store accepted transactions until there are none.
    async fn publish(self: Arc<Self>) {
        loop {
            let gate = self.gate.lock().await;
            let (at, header, contents) = {
                let mut tip = self.tip();
                if tip.pending.is_empty() && !tip.renew {
                    tip.publishing = false;
                    return;
                }
                tip.renew = false;
                let mut contents = BTreeMap::new();
                let mut header = Header {
                    size: tip.state.size,
                    upkeep: tip.pending.is_empty(),
                    lease: tip.held.as_ref().map(|held| held.lease.clone()),
                    ..Header::default()
                };
                for pending in &tip.pending {
                    let txn = &pending.txn;
                    header.ids.push(txn.id.clone());
                    contents.extend(txn.writes.iter().map(|(&b, bytes)| (b, bytes.clone())));
                    // A later transaction must not bring back what this one cut off.
                    let shorter = txn.size < std::mem::replace(&mut header.size, txn.size);
                    if shorter || contents.len() >= GROUP || header.ids.len() == 1000 {
                        break;
                    }
                }
                contents.split_off(&blocks(header.size));
                ((tip.state.seq, tip.state.offset), header, contents)
            };
            let (client, base) = (&self.store.client, &self.store.base);
            let started = Instant::now();
            let lease = header.lease.clone();
            match publish(client, base, at, header, &contents, INLINE).await {
                Ok(frame) => {
                    let mut tip = self.tip();
                    self.step(&mut tip, Arc::new(frame), Some(&contents));
                    if let (Some(lease), Some(held)) = (lease, &mut tip.held) {
                        if lease == held.lease {
                            // Count from before others can have learned of it, and allow
                            // for clocks that run at different speeds.
                            held.until = started + Duration::from_millis(lease.ms / 10 * 9);
                        }
                    }
                    self.maintain(&mut tip);
                }
                Err(error) => {
                    let conflict = error.is::<Conflict>();
                    let result = match conflict {
                        true => self.refresh().await,
                        false => Err(error),
                    };
                    if let Err(error) = result {
                        let error = format!("{error:#}");
                        self.tip().drop_pending(|| Outcome::Unknown(error.clone()));
                    }
                }
            }
            self.progress.notify_waiters();
            drop(gate);
        }
    }

    fn maintain(&self, tip: &mut Tip) {
        let Some(keep) = self.options.keep else {
            return;
        };
        let due =
            tip.state.seq >= tip.kept + COMMITS || tip.written >= BYTES.max(2 * tip.state.size);
        if !due || tip.upkeep.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        (tip.kept, tip.written) = (tip.state.seq, 0);
        let (client, name) = (self.store.client.clone(), self.name.clone());
        let gate = self.gate.clone();
        tip.upkeep = Some(tokio::spawn(async move {
            // Nothing depends on it, and a later commit starts it again.
            if let Err(error) = upkeep::maintain_with(&client, &name, keep, &gate).await {
                eprintln!("append-sqlite: maintenance of {name}: {error:#}");
            }
        }));
    }

    /// Give maintenance time to finish. A program that opens a database only briefly must
    /// not cut off all of it.
    pub async fn close(&self) {
        let upkeep = self.tip().upkeep.take();
        if let Some(mut upkeep) = upkeep {
            if timeout(Duration::from_secs(10), &mut upkeep).await.is_err() {
                self.tip().upkeep = Some(upkeep);
            }
        }
    }

    /// End the lease of a coordinator that does not answer, after everything that it may
    /// still tell others is over. Returns the commit with a transaction that had been
    /// stored already. Otherwise it will never be, except by this process.
    pub async fn take_over(self: &Arc<Self>, txn: Option<&Txn>) -> Result<Option<Arc<Frame>>> {
        let mut renewed = 0;
        loop {
            self.refresh().await?;
            let (lease, wait, seen, at, size) = {
                let tip = self.tip();
                if let Some(txn) = txn {
                    if let Some(frame) = tip.find(&txn.id) {
                        return Ok(Some(frame));
                    }
                    let first = tip.ring.front().map(|frame| frame.header.seq);
                    let whole = first.unwrap_or(tip.state.seq) <= txn.base.seq;
                    ensure!(whole, "too much has happened to find a commit again");
                }
                let Some(lease) = tip.foreign().cloned() else {
                    return Ok(None);
                };
                let stamp = tip.state.lease.as_ref().map_or(0, |(_, stamp)| stamp.ms());
                let old = stamp + lease.ms + SKEW < hlc::wall();
                let wait = Duration::from_millis(if old { 0 } else { lease.ms });
                let wait = wait.saturating_sub(tip.leased.elapsed());
                let at = (tip.state.seq, tip.state.offset);
                (lease, wait, tip.leased, at, tip.state.size)
            };
            if !wait.is_zero() {
                sleep(wait).await;
                self.refresh().await?;
                if self.tip().leased != seen {
                    renewed += 1;
                    if renewed == 3 {
                        bail!("this host cannot reach the coordinator at {}", lease.url);
                    }
                }
                continue;
            }
            let header = Header {
                size,
                upkeep: true,
                lease: Some(Lease { ms: 0, ..lease }),
                ..Header::default()
            };
            let (client, base) = (&self.store.client, &self.store.base);
            match publish(client, base, at, header, &BTreeMap::new(), 0).await {
                Ok(frame) => self.advance(Arc::new(frame)),
                Err(error) if error.is::<Conflict>() => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Become the coordinator, unless another one answers. That can take as long as the
    /// lease of a previous one.
    pub async fn claim(self: &Arc<Self>, url: &str, ms: u64) -> Result<bool> {
        self.refresh().await?;
        if self.tip().held.is_some() {
            return Ok(true);
        }
        if let Some(remote) = self.remote()? {
            if remote.answers().await {
                return Ok(false);
            }
            self.take_over(None).await?;
        }
        {
            let mut tip = self.tip();
            let lease = Lease {
                url: url.to_owned(),
                term: crate::journal::unique(),
                ms,
            };
            let until = Instant::now();
            tip.held = Some(Held { lease, until });
        }
        Ok(self.hold().await.is_ok())
    }

    /// Make sure that this process has the lease, and so knows everything stored.
    pub async fn hold(self: &Arc<Self>) -> Result<(), Refusal> {
        let wait = self.until(|tip| {
            let now = Instant::now();
            let Some(held) = &tip.held else {
                return Some(Err(Refusal::Moved));
            };
            let left = held.until.saturating_duration_since(now);
            if left < Duration::from_millis(held.lease.ms / 2) && !tip.renew {
                tip.renew = true;
                self.kick(tip);
            }
            if left.is_zero() {
                return None;
            }
            Some(Ok(()))
        });
        let result = timeout(Duration::from_secs(10), wait).await;
        result.unwrap_or(Err(Refusal::Busy))
    }

    /// The term of this coordinator, if it is one.
    pub fn term(&self) -> Option<String> {
        let tip = self.tip();
        tip.held.as_ref().map(|held| held.lease.term.clone())
    }

    /// Let others commit directly from now on.
    pub async fn release(self: &Arc<Self>) -> Result<()> {
        let _gate = self.gate.lock().await;
        loop {
            let (lease, at, size) = {
                let mut tip = self.tip();
                tip.drop_pending(|| Outcome::Moved);
                let Some(held) = &tip.held else {
                    return Ok(());
                };
                let at = (tip.state.seq, tip.state.offset);
                (held.lease.clone(), at, tip.state.size)
            };
            let header = Header {
                size,
                upkeep: true,
                lease: Some(Lease { ms: 0, ..lease }),
                ..Header::default()
            };
            let (client, base) = (&self.store.client, &self.store.base);
            match publish(client, base, at, header, &BTreeMap::new(), 0).await {
                Ok(frame) => self.advance(Arc::new(frame)),
                Err(error) if error.is::<Conflict>() => self.refresh().await?,
                Err(error) => return Err(error),
            }
        }
    }
}

fn ensure_exists(state: &State) -> Result<()> {
    ensure!(!state.deleted, "this database was deleted");
    Ok(())
}
