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
    hlc, host,
    journal::{
        blocks, find, load, next, publish, At, Conflict, Frame, Gone, Header, Lease, State, BLOCK,
        PAGE,
    },
    map::Blocks,
    remote::{Refusal, Remote},
    serve,
    store::{Piece, Store},
    upkeep,
    vfs::{Coordination, Options},
};
use anyhow::{bail, ensure, Result};
use bytes::Bytes;
use s3_proxy_client::append::AppendClient;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Range,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, PoisonError,
    },
    time::{Duration, Instant},
};
use tokio::{
    runtime::Handle,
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
/// A client becomes the coordinator if another process has committed this recently.
const COMPANY: Duration = Duration::from_secs(10);
/// It does not if one that could not reach it has committed this recently.
const AWAY: Duration = Duration::from_secs(60);
/// Time before a client tries again to become the coordinator.
const AGAIN: Duration = Duration::from_secs(5);
/// A commit can be in the journal before its coordinator knows. Once it has waited for the
/// answer for twice as long as commits usually take, but within these limits, it looks
/// there before it tells anybody what the latest state is. Whoever reads such a commit in
/// the journal waits for that long, so that nobody who asks the coordinator afterwards
/// misses it.
const DOUBT: std::ops::RangeInclusive<Duration> =
    Duration::from_millis(200)..=Duration::from_secs(2);
/// Hosts' clocks may differ by this much before an old lease is mistaken.
const SKEW: u64 = 60_000;
/// How many checks for newer commits run at once.
const CHECKS: u32 = 2;

/// The parts of the first page's header that every commit changes, and those that
/// describe the size and the free pages.
const COUNTER: Range<usize> = 24..28;
const PAGES: Range<usize> = 28..40;
const STAMP: Range<usize> = 92..100;

/// Which of the shared parts of the first block differ: (pages, anything else).
pub fn compare(old: &[u8], new: &[u8]) -> (bool, bool) {
    let same = |range: Range<usize>| old[range.clone()] == new[range];
    let rest = same(0..COUNTER.start) && same(PAGES.end..STAMP.start) && same(STAMP.end..BLOCK);
    (!same(PAGES), !rest)
}

/// The state that a transaction began with.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Base {
    pub seq: u64,
    /// It also saw accepted transactions that were not stored yet: those up to the second
    /// number. The first changes when such transactions are dropped, and never is the same
    /// in two processes. The coordinator can change before the transaction commits.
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
    /// What had last changed its blocks, the size or free pages, and the rest before it.
    previous: (Vec<(u32, Option<u64>)>, u64, u64),
}

struct Held {
    lease: Lease,
    until: Instant,
    /// The same by the time of day, which goes on while the host sleeps.
    wall: u64,
}

impl Held {
    /// Whether a lease in the journal is still this one.
    fn keeps(&self, lease: &Lease) -> bool {
        lease.term == self.lease.term && lease.ms > 0
    }

    /// For how much longer nobody else commits.
    fn left(&self) -> Duration {
        let left = self.until.saturating_duration_since(Instant::now());
        left.min(Duration::from_millis(self.wall.saturating_sub(hlc::wall())))
    }
}

/// What a client goes by to become the coordinator, or to stop being it.
#[derive(Default)]
struct Election {
    /// When another process last committed that could reach this one.
    company: Option<Instant>,
    /// When one last committed that could not.
    away: Option<Instant>,
    tried: Option<Instant>,
    /// One that cannot reach this process waits for the end of its lease.
    leave: bool,
    leader: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}

/// The last commit with transactions.
#[derive(Clone, Copy, Default)]
struct Group {
    /// Its transactions and those that already waited for the next one.
    count: usize,
    time: Duration,
    end: Option<Instant>,
    /// Commits to go before waiting for its writers again, and after the next failure.
    rest: u32,
    pause: u32,
}

pub struct Tip {
    /// After everything that is known to be stored.
    pub state: Arc<State>,
    /// When this process learned of the last commit in it, and the position up to which a
    /// coordinator is known to know everything.
    seen: Instant,
    known: u64,
    /// The position of the last commit that was sent to be stored, and when that began.
    sent: Option<(u64, Instant)>,
    /// How long commits take to be stored.
    pace: Duration,
    /// When a check began that found nothing newer.
    checked: Option<Instant>,
    /// How long the last such check took.
    check_time: Duration,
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
    group: Group,
    /// The commit that is being stored renews the lease.
    renewing: bool,
    pub ring: VecDeque<Arc<Frame>>,
    ring_bytes: usize,
    hot: Option<Instant>,
    held: Option<Held>,
    /// The term of the own lease while this process ends it.
    leaving: Option<String>,
    /// When this process learned of the present lease.
    leased: Instant,
    /// Position and bytes stored since the last maintenance.
    kept: u64,
    written: u64,
    upkeep: Option<JoinHandle<()>>,
    election: Election,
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
            seen: Instant::now(),
            known: 0,
            sent: None,
            pace: Duration::ZERO,
            checked: None,
            check_time: Duration::ZERO,
            order: 0,
            last: HashMap::new(),
            pages: 0,
            rest: 0,
            pending: VecDeque::new(),
            overlay: HashMap::new(),
            epoch: random(),
            epochs: VecDeque::new(),
            publishing: false,
            renew: false,
            renewing: false,
            group: Group::default(),
            ring: VecDeque::new(),
            ring_bytes: 0,
            hot: None,
            held: None,
            leaving: None,
            leased: Instant::now(),
            upkeep: None,
            election: Election::default(),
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
        let mut previous = (Vec::new(), self.pages, self.rest);
        for (&block, bytes) in &txn.writes {
            previous.0.push((block, self.last.insert(block, order)));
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
            previous,
        });
    }

    /// Take back everything that is not stored, as if it had never been accepted. It must
    /// not be in the way of others, nor of itself when it is accepted again.
    fn withdraw(&mut self) -> VecDeque<Pending> {
        let pending = std::mem::take(&mut self.pending);
        for Pending { previous, .. } in pending.iter().rev() {
            for &(block, order) in &previous.0 {
                match order {
                    Some(order) => self.last.insert(block, order),
                    None => self.last.remove(&block),
                };
            }
            (self.pages, self.rest) = (previous.1, previous.2);
        }
        pending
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
        for pending in self.withdraw() {
            let _ = pending.reply.send(outcome());
        }
        self.end_epoch();
        self.order += 1;
        self.note(self.order);
    }

    fn end_epoch(&mut self) {
        self.overlay.clear();
        self.epochs.push_back((self.epoch, self.stored()));
        self.epoch = self.epoch.wrapping_add(1);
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
        let own = own.or(self.leaving.as_ref());
        let lease = self.state.lease.as_ref().map(|(lease, _)| lease);
        lease.filter(|lease| Some(&lease.term) != own)
    }

    /// Whether this process is the coordinator, and not only about to be.
    fn leads(&self) -> bool {
        self.held.is_some() && self.state.lease.is_some() && self.foreign().is_none()
    }

    /// Whether this coordinator may have stored a commit without knowing.
    fn doubtful(&self) -> bool {
        let doubt = self.held.as_ref().map_or(0, |held| held.lease.doubt);
        let sent = self.sent.filter(|&(seq, _)| seq >= self.state.seq);
        sent.is_some_and(|(_, at)| at.elapsed() >= Duration::from_millis(doubt))
    }

    /// Until when a coordinator could tell others of an older state than this one.
    fn uncertain(&self) -> Option<Instant> {
        let lease = self.foreign().filter(|_| self.state.seq > self.known)?;
        let doubt = Duration::from_millis(lease.doubt).max(*DOUBT.start());
        // Clocks may run at different speeds.
        Some(self.seen + doubt * 5 / 4)
    }

    /// The client that coordinates should end its lease.
    pub fn leaves(&self) -> bool {
        self.election.leave || self.held.is_none()
    }

    /// The commit with a transaction that was sent to a coordinator at this position.
    fn stored_since(&self, id: &str, seq: u64) -> Result<Option<Arc<Frame>>> {
        let found = self.find(id);
        let first = self.ring.front().map(|frame| frame.header.seq);
        let whole = first.unwrap_or(self.state.seq) <= seq;
        ensure!(
            found.is_some() || whole,
            "too much has happened to find a commit again"
        );
        Ok(found)
    }

    fn find(&self, id: &str) -> Option<Arc<Frame>> {
        let mut frames = self.ring.iter().rev();
        frames
            .find(|f| f.header.ids.iter().any(|i| i == id))
            .cloned()
    }
}

fn random() -> u64 {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).expect("system randomness");
    u64::from_le_bytes(bytes)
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
    /// Connections.
    users: AtomicUsize,
    tip: Mutex<Tip>,
    /// Checks of whether the tip is the latest, see `sync`.
    checks: Semaphore,
    /// Held for each commit, so that maintenance gets its turn too.
    gate: Arc<tokio::sync::Mutex<()>>,
    turns: Arc<Semaphore>,
    /// Something was stored or dropped, or a lease has changed.
    progress: Notify,
    /// A transaction was accepted.
    arrival: Notify,
    remote: Mutex<Option<(String, Arc<Remote>)>>,
    /// The term of a coordinator that did not answer, and when to try again.
    silent: Mutex<Option<(String, Instant)>>,
}

impl Hub {
    /// Returns `None` if there is no such database.
    pub async fn open(
        client: &AppendClient,
        name: &str,
        options: &Options,
    ) -> Result<Option<Arc<Self>>> {
        let store = Store::new(client, name, options.cache);
        let started = Instant::now();
        let Some(state) = find(client, &store.base, At::Latest).await? else {
            return Ok(None);
        };
        ensure!(!state.deleted, "this database was deleted");
        let mut tip = Tip::new(state);
        // Rather ask a coordinator, if there is one.
        tip.checked = tip.state.lease.is_none().then_some(started);
        if tip.first.is_none() {
            // To tell what the next change by another process does to it. SQLite reads it
            // first anyway, and then it is in the cache.
            tip.first = first(&store, &tip.state).await.ok();
        }
        Ok(Some(Arc::new(Self {
            name: name.to_owned(),
            store,
            options: options.clone(),
            users: AtomicUsize::new(0),
            tip: Mutex::new(tip),
            checks: Semaphore::new(CHECKS as usize),
            gate: Default::default(),
            turns: Arc::new(Semaphore::new(1)),
            progress: Notify::new(),
            arrival: Notify::new(),
            remote: Mutex::default(),
            silent: Mutex::default(),
        })))
    }

    pub fn tip(&self) -> MutexGuard<'_, Tip> {
        self.tip.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count a connection.
    pub fn join(&self) {
        self.users.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns whether this was the last connection.
    pub fn quit(&self) -> bool {
        self.users.fetch_sub(1, Ordering::Relaxed) == 1
    }

    /// The host of this process, for others to know whether they can reach it.
    fn host(&self) -> Option<String> {
        (self.options.coordination != Coordination::None).then(|| host::here().to_owned())
    }

    /// Whether this process may ask the holder of a lease.
    fn reaches(&self, lease: &Lease) -> bool {
        let here = lease.host.as_deref().is_none_or(|at| at == host::here());
        here && self.options.coordination != Coordination::None
    }

    /// Wait until something about the tip gives a result.
    pub async fn until<T>(&self, mut check: impl FnMut(&mut Tip) -> Option<T>) -> T {
        loop {
            let progress = self.progress.notified();
            if let Some(result) = check(&mut self.tip()) {
                return result;
            }
            progress.await;
        }
    }

    /// The coordinator to ask, unless this is the coordinator or there is none that it can
    /// reach.
    fn remote(&self) -> Result<Option<Arc<Remote>>> {
        let lease = self.tip().foreign().cloned();
        let Some(lease) = lease.filter(|lease| self.reaches(lease)) else {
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

    /// Read ahead of a scan. If this fails, the scan finds out itself.
    pub fn prefetch(self: &Arc<Self>, runtime: &Handle, state: Arc<State>, blocks: Range<u32>) {
        let hub = self.clone();
        runtime.spawn(async move { drop(hub.store.prefetch(&state, blocks).await) });
    }

    /// The most that is read ahead of a scan, in blocks. The cache must hold it for a while.
    pub fn horizon(&self) -> u32 {
        (self.options.cache / 16 / BLOCK).min(1024) as u32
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
        state.apply(&self.store.base, &frame);
        hlc::observe(state.hlc);
        tip.seen = Instant::now();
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
            self.witness(tip, header);
            self.foreign_change(tip, header, size, contents);
        }
        if let Some(term) = &header.leave {
            self.witness(tip, header);
            let held = tip.held.as_ref().map(|held| &held.lease);
            tip.election.leave |= held.is_some_and(|held| held.client && held.term == *term);
        }
        if header.lease.is_some() {
            tip.leased = Instant::now();
            let lost = tip
                .held
                .take_if(|held| !header.lease.as_ref().is_some_and(|lease| held.keeps(lease)));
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

    /// Remember whether another process could reach this one as the coordinator.
    fn witness(&self, tip: &mut Tip, header: &Header) {
        self.met(tip, header.host.as_deref());
    }

    /// Remember a commit of another process, on some host.
    fn met(&self, tip: &mut Tip, host: Option<&str>) {
        let near = host.is_some_and(|at| at == host::here() || self.options.listen.is_some());
        let when = match near {
            true => &mut tip.election.company,
            false => &mut tip.election.away,
        };
        *when = Some(Instant::now());
    }

    /// Become the coordinator if that would help this process and others.
    fn elect(self: &Arc<Self>, tip: &mut Tip) {
        let within = |when: Option<Instant>, time| when.is_some_and(|at| at.elapsed() < time);
        let election = &tip.election;
        if self.options.coordination != Coordination::InProcess
            || self.users.load(Ordering::Relaxed) == 0
            || tip.held.is_some()
            || tip.state.lease.is_some()
            || !within(election.company, COMPANY)
            || within(election.away, AWAY)
            || within(election.tried, AGAIN)
            || (election.leader.as_ref()).is_some_and(|(_, task)| !task.is_finished())
        {
            return;
        }
        tip.election.tried = Some(Instant::now());
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(serve::lead(self.clone(), self.options.listen, stopped));
        tip.election.leader = Some((stop, task));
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
        let pending = tip.withdraw();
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
        tip.end_epoch();
        tip.note(order);
        let leads = tip.leads();
        for pending in pending {
            if leads {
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
                        let (held, leaving) = (tip.held.take(), tip.leaving.take());
                        let (sent, pace) = (tip.sent, tip.pace);
                        let election = std::mem::take(&mut tip.election);
                        *tip = Tip::new(state);
                        tip.election = election;
                        (tip.leaving, tip.sent, tip.pace) = (leaving, sent, pace);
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
        // Everybody who waits here is served by the next check. It does not wait for the one
        // before if that takes long.
        let fast = self.tip().check_time < Duration::from_millis(10);
        let permits = if fast { CHECKS } else { 1 };
        let _permit = self.checks.acquire_many(permits).await?;
        if fresh(&self.tip()) {
            return deleted(&self.tip());
        }
        let started = Instant::now();
        let leads = {
            let tip = self.tip();
            tip.leads() && !tip.doubtful()
        };
        let mut done = leads && self.hold().await.is_ok();
        if let (false, Some(remote)) = (done, self.answering()) {
            let after = self.tip().state.seq;
            match remote.view(after, None).await {
                Ok(view) => {
                    self.learn(&view.frames, view.hot);
                    let mut tip = self.tip();
                    tip.known = tip.known.max(view.seq);
                    done = view.seq <= tip.state.seq;
                }
                Err(Refusal::Silent(_)) => self.silence(&remote),
                Err(_) => {}
            }
        }
        if !done {
            // The journal has everything, but a coordinator may not know its end yet.
            self.refresh().await?;
        }
        let mut tip = self.tip();
        tip.checked = tip.checked.max(Some(started));
        tip.check_time = started.elapsed();
        deleted(&tip)
    }

    fn learn(&self, frames: &[Arc<Frame>], hot: Duration) {
        let mut tip = self.tip();
        for frame in frames {
            self.step(&mut tip, frame.clone(), None);
            tip.known = tip.known.max(frame.header.seq + 1);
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

    /// The latest stored state after a `sync`, once nobody can be told of an older one.
    pub async fn latest(&self) -> Snapshot {
        let (snapshot, until) = (self.snapshot(), self.tip().uncertain());
        if let Some(until) = until {
            tokio::time::sleep_until(until.into()).await;
        }
        snapshot
    }

    /// Make sure, as the coordinator, that nothing newer than the tip was stored.
    pub async fn assure(self: &Arc<Self>) -> Result<(), Refusal> {
        self.hold().await?;
        if self.tip().doubtful() {
            // Everybody who waits here is served by one look at the journal.
            let looked = self.sync(Instant::now()).await;
            looked.map_err(|_| Refusal::Busy)?;
            self.hold().await?;
        }
        Ok(())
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
                own.apply(&self.store.base, frame);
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

    /// Read the journal if somebody else has read further. They can see a commit there
    /// before this process gets the answer that it is stored.
    async fn catch_up(&self, base: &Base) {
        if base.accepted.is_none() && self.tip().state.seq < base.seq {
            // Otherwise the transaction is refused.
            if let Err(error) = self.refresh().await {
                eprintln!("append-sqlite: {error:#}");
            }
        }
    }

    /// For a transaction that began before this process read the database, such as one of
    /// a client that found a coordinator only later. Returns the oldest position that is
    /// known here and its number, if nothing between them changed what it has read.
    async fn look_back(&self, txn: &Txn) -> Result<Option<(u64, u64)>> {
        let oldest = self.tip().orders.front().copied();
        let from = txn.base.seq;
        let Some((seq, order)) = oldest.filter(|&(seq, _)| from < seq) else {
            return Ok(None);
        };
        if txn.base.accepted.is_some() || seq - from > RING as u64 {
            return Ok(None);
        }
        let (client, base) = (&self.store.client, &self.store.base);
        let mut at = from - from % PAGE;
        let mut first = None;
        while at < seq {
            let frames = next(client, base, at, 0).await?;
            ensure!(!frames.is_empty(), "a part of the journal is missing");
            at += frames.len() as u64;
            for frame in frames {
                let header = &frame.header;
                if header.seq < from || header.seq >= seq || header.upkeep {
                    continue;
                }
                let read = Blocks::from_runs(&header.runs);
                let read = |block: u32| block > 0 && read.contains(block);
                if header.deleted
                    || txn.pages
                    || txn.rest
                    || txn.reads.iter().any(read)
                    || txn.writes.keys().any(|&block| read(block))
                {
                    return Ok(None);
                }
                if header.runs.first().is_some_and(|run| run.0 == 0) {
                    first = Some(frame);
                }
            }
        }
        if let Some(frame) = first {
            // Its own first block still has everything else that it has read there.
            let new = frame.blocks().and_then(|blocks| blocks.get(&0).cloned());
            let (Some(mine), Some(new)) = (txn.writes.get(&0), new) else {
                return Ok(None);
            };
            if compare(mine, &new).1 {
                return Ok(None);
            }
        }
        Ok(Some((seq, order)))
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
        self.catch_up(base).await;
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
        // The position before which no coordinator can have stored it.
        let mut sent = None;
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
                let from = *sent.get_or_insert_with(|| self.tip().state.seq);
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
                            // It may have been stored before the answer to that was lost.
                            let stored = self.tip().stored_since(&txn.id, from);
                            match stored {
                                Ok(Some(frame)) => {
                                    self.latest().await;
                                    return Outcome::Stored {
                                        frame,
                                        alone: false,
                                    };
                                }
                                Ok(None) => {}
                                Err(error) => return unknown(error),
                            }
                            let lease = self.tip().foreign().cloned();
                            if lease.is_none_or(|lease| lease.term != remote.term) {
                                continue;
                            }
                        }
                        self.silence(&remote);
                        match self.take_over(Some((&txn.id, from))).await {
                            Ok(Some(frame)) => {
                                // Not before everybody can see it.
                                self.latest().await;
                                return Outcome::Stored {
                                    frame,
                                    alone: false,
                                };
                            }
                            Ok(None) => Outcome::Moved,
                            Err(error) => return unknown(error),
                        }
                    }
                    Err(error) => return unknown(error.into()),
                }
            } else if self.tip().foreign().is_some() {
                // This process cannot ask it, so it waits until the lease is over.
                match self.take_over(None).await {
                    Ok(_) => Outcome::Moved,
                    Err(error) => return unknown(error),
                }
            } else {
                self.accept(txn.clone(), turn.take(), None).await
            };
            if !matches!(outcome, Outcome::Moved) {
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
        self.catch_up(&txn.base).await;
        let older = self.look_back(&txn).await.unwrap_or_default();
        let result = loop {
            let missing = {
                let mut tip = self.tip();
                let held = tip.held.as_ref().map(|held| &*held.lease.term);
                if tip.foreign().is_some() || (term.is_some() && term != held) {
                    return Outcome::Moved;
                }
                let first = tip.first.is_some() || tip.overlay.contains_key(&0);
                if first {
                    let older = older.filter(|older| tip.orders.front() == Some(older));
                    let base = tip.contained(&txn.base).or(older.map(|(_, order)| order));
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
            let first = match first(&self.store, &missing).await {
                Ok(first) => first,
                Err(error) => {
                    eprintln!("append-sqlite: {error:#}");
                    return Outcome::Conflict;
                }
            };
            let mut tip = self.tip();
            if tip.state.seq == missing.seq {
                tip.first = Some(first);
            }
        };
        self.arrival.notify_one();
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
            self.gather().await;
            let gate = self.gate.lock().await;
            let (at, header, contents) = {
                let mut tip = self.tip();
                if tip.pending.is_empty() && !tip.renew {
                    tip.publishing = false;
                    return;
                }
                tip.renew = false;
                tip.renewing = tip.held.is_some();
                let doubt = (2 * tip.pace).clamp(*DOUBT.start(), *DOUBT.end());
                let again = tip.sent.is_some_and(|(seq, _)| seq == tip.state.seq);
                // An attempt before this one may still turn out to be stored.
                if let Some(held) = tip.held.as_mut().filter(|_| !again) {
                    held.lease.doubt = doubt.as_millis() as u64;
                }
                let mut contents = BTreeMap::new();
                let mut header = Header {
                    size: tip.state.size,
                    upkeep: tip.pending.is_empty(),
                    lease: tip.held.as_ref().map(|held| held.lease.clone()),
                    host: self.host().filter(|_| !tip.pending.is_empty()),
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
            let (started, wall) = (Instant::now(), hlc::wall());
            let lease = header.lease.clone();
            let changed = !header.ids.is_empty();
            let count = header.ids.len();
            let sending = || {
                let mut tip = self.tip();
                if tip.sent.is_none_or(|(seq, _)| seq != at.0) {
                    tip.sent = Some((at.0, Instant::now()));
                }
            };
            let result = publish(client, base, at, header, &contents, INLINE, sending).await;
            self.tip().renewing = false;
            match result {
                Ok((frame, refused)) => {
                    let mut tip = self.tip();
                    if let Some((_, sent)) = tip.sent {
                        // Follow at once if it takes longer.
                        let took = sent.elapsed().min(*DOUBT.end());
                        tip.pace = took.max((3 * tip.pace + took) / 4);
                    }
                    // They do not show in the journal, and would lose again and again
                    // against this process, which always knows first where it ends.
                    refused
                        .iter()
                        .for_each(|host| self.met(&mut tip, Some(host)));
                    self.step(&mut tip, Arc::new(frame), Some(&contents));
                    if let (Some(lease), Some(held)) = (lease, &mut tip.held) {
                        if held.keeps(&lease) {
                            // Count from before others can have learned of it, and allow
                            // for clocks that run at different speeds.
                            held.until = started + Duration::from_millis(lease.ms / 10 * 9);
                            held.wall = wall + lease.ms / 10 * 9;
                        }
                    }
                    if changed {
                        tip.group.count = count + tip.pending.len();
                        tip.group.time = started.elapsed();
                        tip.group.end = Some(Instant::now());
                        self.elect(&mut tip);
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

    /// Writers whose transactions were just stored often have the next one at once. Let them
    /// catch up with the first of them, or each group would have to wait for the commit of
    /// the other.
    async fn gather(&self) {
        let (mut waiting, step, end) = {
            let mut tip = self.tip();
            let waiting = tip.pending.len();
            let group = &mut tip.group;
            let recent = group.end.is_some_and(|end| end.elapsed() < group.time);
            let step = group.time / 16;
            if waiting == 0 || waiting >= group.count || !recent || step < Duration::from_millis(2)
            {
                return;
            }
            if group.rest > 0 {
                group.rest -= 1;
                return;
            }
            (waiting, step, Instant::now() + group.time / 2)
        };
        let before = waiting;
        let all = async {
            loop {
                let arrival = self.arrival.notified();
                {
                    let tip = self.tip();
                    if tip.pending.len() >= tip.group.count {
                        return;
                    }
                }
                arrival.await;
            }
        };
        tokio::pin!(all);
        while Instant::now() < end && timeout(step, &mut all).await.is_err() {
            // Each of them first checks whether it has the latest state.
            let checking = self.checks.available_permits() < CHECKS as usize;
            let now = self.tip().pending.len();
            if std::mem::replace(&mut waiting, now) == now && !checking {
                break;
            }
        }
        let mut tip = self.tip();
        let came = tip.pending.len() > before;
        let group = &mut tip.group;
        // If nobody came, do not wait for a while.
        group.pause = if came {
            0
        } else {
            (group.pause * 2).clamp(1, 16)
        };
        group.rest = group.pause;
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
        let leader = self.tip().election.leader.take();
        if let Some((stop, mut task)) = leader {
            let _ = stop.send(());
            // The others go on at once if this ends its lease, and otherwise a bit later.
            let _ = timeout(Duration::from_secs(5), &mut task).await;
        }
        let upkeep = self.tip().upkeep.take();
        if let Some(mut upkeep) = upkeep {
            if timeout(Duration::from_secs(10), &mut upkeep).await.is_err() {
                self.tip().upkeep = Some(upkeep);
            }
        }
    }

    /// End the lease of a coordinator that does not answer or cannot be asked, after
    /// everything that it may still tell others is over. Returns the commit with a
    /// transaction that was sent to it at some position, if it was stored. Otherwise it
    /// will never be, except by this process.
    pub async fn take_over(
        self: &Arc<Self>,
        txn: Option<(&str, u64)>,
    ) -> Result<Option<Arc<Frame>>> {
        // Since when this waits for the present lease, and what that was then.
        let mut since: Option<(Instant, String, Instant)> = None;
        loop {
            self.refresh().await?;
            let (lease, wait, leased, at, size) = {
                let tip = self.tip();
                if let Some((id, sent)) = txn {
                    if let Some(frame) = tip.stored_since(id, sent)? {
                        return Ok(Some(frame));
                    }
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
            let seen = since.as_ref().filter(|(_, term, _)| *term == lease.term);
            let mut header = Header {
                size,
                upkeep: true,
                host: self.host(),
                ..Header::default()
            };
            if wait.is_zero() {
                header.lease = Some(Lease {
                    ms: 0,
                    ..lease.clone()
                });
            } else if let Some((start, _, first)) = seen {
                let limit = Duration::from_millis(3 * lease.ms);
                if start.elapsed() > limit && leased != *first {
                    bail!("this process cannot use the coordinator at {}", lease.url);
                }
                sleep(match lease.client {
                    // It ends the lease as soon as it sees that it was asked to.
                    true => wait.min(Duration::from_millis(100)),
                    false => wait,
                })
                .await;
                continue;
            } else {
                since = Some((Instant::now(), lease.term.clone(), leased));
                if !lease.client {
                    continue;
                }
                header.leave = Some(lease.term);
            }
            let asks = header.leave.is_some();
            let (client, base) = (&self.store.client, &self.store.base);
            match publish(client, base, at, header, &BTreeMap::new(), 0, || ()).await {
                Ok((frame, _)) => self.advance(Arc::new(frame)),
                Err(error) if error.is::<Conflict>() => {
                    if asks {
                        since = None;
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Become the coordinator, unless another one answers. That can take as long as the
    /// lease of a previous one.
    pub async fn claim(self: &Arc<Self>, lease: Lease) -> Result<bool> {
        self.refresh().await?;
        if self.tip().held.is_some() {
            return Ok(true);
        }
        if let Some(remote) = self.remote()? {
            // A client only fills in for one that does nothing else.
            let first = !lease.client && self.tip().foreign().is_some_and(|held| held.client);
            if !first && remote.answers().await {
                return Ok(false);
            }
            self.take_over(None).await?;
        }
        {
            let mut tip = self.tip();
            if tip.foreign().is_some() {
                return Ok(false);
            }
            tip.election.leave = false;
            tip.held = Some(Held {
                lease,
                until: Instant::now(),
                wall: 0,
            });
        }
        Ok(self.hold().await.is_ok())
    }

    /// Make sure that this process has the lease, and so knows everything stored.
    pub async fn hold(self: &Arc<Self>) -> Result<(), Refusal> {
        let wait = self.until(|tip| {
            let Some(held) = &tip.held else {
                return Some(Err(Refusal::Moved));
            };
            let left = held.left();
            let renews = tip.renew || tip.renewing;
            if left < Duration::from_millis(held.lease.ms / 2) && !renews {
                tip.renew = true;
                self.kick(tip);
            }
            if tip.doubtful() && !tip.publishing {
                // The next commit tells what became of the last.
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
        // Others can commit as soon as the end of the lease is stored, and that can be long
        // before this process knows. So it must stop to tell the latest state before.
        let lease = {
            let mut tip = self.tip();
            let Some(held) = tip.held.take() else {
                return Ok(());
            };
            tip.leaving = Some(held.lease.term.clone());
            tip.drop_pending(|| Outcome::Moved);
            held.lease
        };
        let result = self.end(&lease).await;
        // If this has failed, the others have to wait until it is over.
        self.tip().leaving = None;
        self.progress.notify_waiters();
        result
    }

    async fn end(&self, lease: &Lease) -> Result<()> {
        loop {
            let (at, size) = {
                let tip = self.tip();
                if tip.foreign().is_some() {
                    return Ok(());
                }
                ((tip.state.seq, tip.state.offset), tip.state.size)
            };
            let header = Header {
                size,
                upkeep: true,
                lease: Some(Lease {
                    ms: 0,
                    ..lease.clone()
                }),
                ..Header::default()
            };
            let (client, base) = (&self.store.client, &self.store.base);
            match publish(client, base, at, header, &BTreeMap::new(), 0, || ()).await {
                Ok((frame, _)) => {
                    self.advance(Arc::new(frame));
                    return Ok(());
                }
                Err(error) if error.is::<Conflict>() => self.refresh().await?,
                Err(error) => return Err(error),
            }
        }
    }
}

/// The first block of a state.
async fn first(store: &Store, state: &Arc<State>) -> Result<Bytes> {
    let mut first = vec![0; BLOCK];
    let piece = Piece {
        source: 0,
        target: 0,
        length: BLOCK,
    };
    store.read(state, vec![(0, piece)], &mut first).await?;
    Ok(first.into())
}

fn ensure_exists(state: &State) -> Result<()> {
    ensure!(!state.deleted, "this database was deleted");
    Ok(())
}
