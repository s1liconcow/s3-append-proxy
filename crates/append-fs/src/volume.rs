//! A volume's journal: replay, freshness, group commit, checkpoints and leases.
//!
//! Every gateway holds a replica of the catalog at some journal position. A
//! mutation is evaluated against the replica and appended with that position
//! as the expected offset. The append succeeds only if the replica was
//! current, so success also proves the evaluation was.

use crate::{
    cache::Cache,
    catalog::{decode_page, Blob, Catalog, Edits, Page, Txn},
    frame::{self, Digest, BATCH, BEGIN, FORMAT, HEADER, SEAL},
    grant::{self, Demand, GrantOptions, Grants, Time},
    lend::{self, Lent, Recall},
    model::*,
    ops::{fail, Context as OpContext, Errno, Op, Out, Res},
    store::{self, Conflict, Store},
};
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use minicbor::{Decode, Decoder, Encode, Encoder};
use parking_lot::{Mutex, RwLock};
use s3_proxy_client::append::AppendClient;
use s3afs::protocol::Kind;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Weak,
    },
    task::{self, Waker},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime,
    sync::{oneshot, watch, Notify},
    time::Instant,
};

const MAX_BATCH_OPS: usize = 1024;
/// How often to look whether another gateway revoked a grant that is in use.
/// Changes by others wait for that. With a slow journal, look less often than
/// this, so that it takes little of the time.
const WATCH: Duration = Duration::from_millis(2);
/// Inline bytes and catalog edits per journal frame.
const MAX_BATCH_BYTES: usize = 3 * 1024 * 1024;
/// Batches allowed past the rotation point while a checkpoint uploads.
const EPOCH_SLACK: u32 = 1024;
const RECEIPT_LIFETIME: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug)]
pub struct Options {
    /// Hide other gateways' changes for up to this long. Zero checks the
    /// journal before every read.
    pub max_staleness: Duration,
    pub cache_bytes: usize,
    /// Acknowledge writes from memory and publish them in the background.
    pub writeback: bool,
    /// Memory for writes not yet published, and for files being uploaded.
    pub dirty_bytes: usize,
    pub transfers: usize,
    pub epoch_batches: u32,
    pub epoch_bytes: u64,
    pub lease: Duration,
    pub grant: GrantOptions,
    /// Give up on an unavailable append service after this long.
    pub deadline: Duration,
    /// Store files of mounts in which macOS keeps nothing but its own tag.
    pub keep_tags: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_staleness: Duration::ZERO,
            cache_bytes: 256 * 1024 * 1024,
            writeback: false,
            dirty_bytes: 128 * 1024 * 1024,
            transfers: 16,
            epoch_batches: 512,
            epoch_bytes: 64 * 1024 * 1024,
            lease: Duration::from_secs(60),
            grant: GrantOptions::default(),
            deadline: Duration::from_secs(30),
            keep_tags: !cfg!(target_os = "macos"),
        }
    }
}

/// The volume's immutable descriptor.
#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Format {
    #[n(0)]
    pub major: u32,
    #[cbor(n(1), with = "minicbor::bytes")]
    pub uuid: Vec<u8>,
    #[n(2)]
    pub created: i64,
    #[n(3)]
    pub uid: u32,
    #[n(4)]
    pub gid: u32,
    #[n(5)]
    pub mode: u32,
    #[n(6)]
    pub max_bytes: u64,
    #[n(7)]
    pub max_inodes: u64,
}

impl Format {
    pub fn new(uid: u32, gid: u32, mode: u32, max_bytes: u64, max_inodes: u64) -> Result<Self> {
        let mut uuid = vec![0; 16];
        getrandom::fill(&mut uuid)?;
        Ok(Self {
            major: 1,
            uuid,
            created: now(),
            uid,
            gid,
            mode,
            max_bytes,
            max_inodes,
        })
    }

    fn genesis(&self) -> Catalog {
        let mut catalog = Catalog::default();
        let root = Inode {
            kind: Kind::Dir,
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            nlink: 2,
            size: 0,
            atime: self.created,
            mtime: self.created,
            ctime: self.created,
            version: 1,
            parent: ROOT,
            symlink: vec![],
            rdev: None,
        };
        let control = Control {
            next_ino: ROOT + 1,
            inodes: 1,
            bytes: 0,
        };
        catalog.put(inode_key(ROOT).into(), encode(&root));
        catalog.put(control_key().into(), encode(&control));
        catalog
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
struct Begin {
    #[cbor(n(0), with = "minicbor::bytes")]
    uuid: Vec<u8>,
    #[n(1)]
    epoch: u64,
    /// Digest of the frame that sealed the previous epoch. Zero for the first.
    #[cbor(n(2), with = "minicbor::bytes")]
    prior: Vec<u8>,
    #[n(3)]
    revision: u64,
    #[cbor(n(4), with = "minicbor::bytes")]
    root: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
struct Seal {
    #[cbor(n(0), with = "minicbor::bytes")]
    uuid: Vec<u8>,
    #[n(1)]
    epoch: u64,
    #[n(2)]
    tail: u64,
    #[n(3)]
    revision: u64,
    #[cbor(n(4), with = "minicbor::bytes")]
    root: Vec<u8>,
}

struct Batch {
    base: u64,
    count: u32,
    edits: Edits,
}

impl Batch {
    /// Payload prefix, then inline file bytes, then the encoded edits. Inline
    /// bytes come first so their offsets do not depend on the edits.
    fn encode(&self, nonce: &[u8; 16], inline: &[Bytes]) -> Vec<u8> {
        let mut out = Encoder::new(Vec::new());
        let encoded = (|| {
            out.array(5)?
                .bytes(nonce)?
                .u64(self.base)?
                .u32(self.count)?
                .array(self.edits.ranges.len() as u64 * 2)?;
            for (low, high) in &self.edits.ranges {
                out.bytes(low)?.bytes(high)?;
            }
            out.array(self.edits.rows.len() as u64 * 2)?;
            for (key, value) in &self.edits.rows {
                out.bytes(key)?;
                match value {
                    Some(value) => out.bytes(value)?,
                    None => out.null()?,
                };
            }
            Ok::<_, minicbor::encode::Error<std::convert::Infallible>>(())
        })();
        encoded.expect("encoding into memory");
        let edits = out.into_writer();
        let length: usize = inline.iter().map(Bytes::len).sum();
        let prefix = (length as u32).to_be_bytes();
        let mut parts: Vec<&[u8]> = vec![&prefix];
        parts.extend(inline.iter().map(|bytes| bytes.as_ref()));
        parts.push(&edits);
        frame::encode_parts(BATCH, &parts)
    }

    fn decode(payload: &[u8]) -> Result<Self> {
        ensure!(payload.len() >= 4, "invalid batch");
        let inline = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
        let edits = payload.get(4 + inline..).context("invalid batch")?;
        let mut input = Decoder::new(edits);
        ensure!(input.array()? == Some(5), "invalid batch");
        input.bytes()?;
        let (base, count) = (input.u64()?, input.u32()?);
        let mut edits = Edits::default();
        for _ in 0..input.array()?.context("invalid batch")? / 2 {
            edits
                .ranges
                .push((input.bytes()?.into(), input.bytes()?.into()));
        }
        for _ in 0..input.array()?.context("invalid batch")? / 2 {
            let key = input.bytes()?.into();
            let value = match input.datatype()? {
                minicbor::data::Type::Null => {
                    input.null()?;
                    None
                }
                _ => Some(Blob::from(input.bytes()?)),
            };
            edits.rows.push((key, value));
        }
        Ok(Self { base, count, edits })
    }
}

/// A replica of the volume at one journal position.
pub struct State {
    pub catalog: Catalog,
    pub revision: u64,
    epoch: u64,
    tail: u64,
    batches: u32,
    /// Digest and contents of the terminal frame, once the epoch has one.
    sealed: Option<(Digest, Seal)>,
}

struct Pending {
    op: Op,
    lease: u64,
    done: oneshot::Sender<Res<Out>>,
}

/// Mutations that wait for their commit.
#[derive(Default)]
struct Queue {
    waiting: VecDeque<Pending>,
    /// Whether some `Commits` will take them.
    running: bool,
}

impl Queue {
    fn next(&mut self) -> Vec<Pending> {
        let (mut count, mut weight) = (0, 0);
        for request in &self.waiting {
            weight += request.op.weight();
            if count > 0 && (count == MAX_BATCH_OPS || weight > MAX_BATCH_BYTES) {
                break;
            }
            count += 1;
        }
        self.waiting.drain(..count).collect()
    }
}

/// Commits what is queued. At most one of these exists for a volume.
struct Commits(Arc<Volume>);

impl Commits {
    /// With `lend`, a caller that waits for the first batch polls this.
    async fn run(self, lend: bool) {
        let volume = &self.0;
        let (mut first, mut lent) = (true, lend);
        loop {
            let batch = {
                let mut queue = volume.queue.lock();
                if queue.waiting.is_empty() {
                    queue.running = false;
                    return;
                }
                queue.next()
            };
            if !std::mem::take(&mut first) && std::mem::take(&mut lent) {
                tokio::task::yield_now().await;
            }
            volume.commit(batch).await;
            let full = {
                let state = volume.state.read();
                state.batches >= volume.options.epoch_batches
                    || state.tail >= volume.options.epoch_bytes
            };
            if full {
                tokio::task::yield_now().await;
                if let Err(error) = volume.rotate().await {
                    tracing::warn!("could not rotate the journal: {error:#}");
                }
            }
        }
    }
}

impl Drop for Commits {
    /// After a panic, nothing is known about the replica. Fail all callers.
    fn drop(&mut self) {
        let mut queue = self.0.queue.lock();
        if queue.running && std::thread::panicking() {
            self.0.damaged.store(true, Ordering::Relaxed);
            queue.waiting.clear();
        }
    }
}

pub struct Volume {
    this: Weak<Self>,
    /// Runs commits that have to wait.
    runtime: runtime::Handle,
    pub name: String,
    pub format: Format,
    pub options: Options,
    pub session: u64,
    pub(crate) store: Store,
    pub(crate) cache: Cache,
    state: RwLock<State>,
    /// Counts probes begun, and the latest that finished successfully.
    probe: tokio::sync::Mutex<()>,
    probes: AtomicU64,
    confirmed: AtomicU64,
    /// When the last probe or commit began that proved the replica current.
    fresh_at: Mutex<Option<Time>>,
    grants: Grants,
    /// Signals that this gateway's grant was recorded or revoked.
    grant: Arc<Notify>,
    lent: Lent,
    queue: Mutex<Queue>,
    pub(crate) revisions: watch::Sender<u64>,
    opens: Mutex<HashMap<u64, u32>>,
    /// Increments when another gateway revokes this session.
    lease: AtomicU64,
    /// Whether this gateway should find its session record in the catalog.
    joined: AtomicBool,
    /// Set while this gateway gives up a grant that nobody revoked.
    yielding: AtomicBool,
    damaged: AtomicBool,
    reap: Notify,
    pub(crate) dirty: crate::data::Dirty,
    pub(crate) small: Mutex<HashMap<u64, u32>>,
    leases: Mutex<HashMap<u64, (Session, Instant)>>,
    pub stats: Stats,
}

#[derive(Default)]
pub struct Stats {
    pub batches: AtomicU64,
    pub operations: AtomicU64,
    pub conflicts: AtomicU64,
    pub probes: AtomicU64,
    /// Reads that a grant spared a probe.
    pub granted: AtomicU64,
    pub fetched: AtomicU64,
    pub uploaded: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub repacked: AtomicU64,
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_nanos() as i64)
}

pub(crate) fn epoch_name(epoch: u64) -> String {
    format!("epoch/{epoch:016x}")
}

pub fn valid_volume(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 128
            && !matches!(name, "." | "..")
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)),
        "a volume name has 1 to 128 ASCII letters, digits, dots, underscores or hyphens"
    );
    Ok(())
}

/// Create a volume. Fails if the name is taken.
pub async fn format(client: AppendClient, name: &str, format: &Format) -> Result<()> {
    ensure!(
        create(client, name, format).await?,
        "volume {name} already exists"
    );
    Ok(())
}

/// Create a volume unless it exists. Returns whether this call created it.
pub async fn create(client: AppendClient, name: &str, format: &Format) -> Result<bool> {
    valid_volume(name)?;
    let store = Store::new(client, name, 4, Options::default().deadline);
    let body = frame::encode(FORMAT, &minicbor::to_vec(format)?);
    if let Err(Conflict) = store.append("super", 0, body.into()).await? {
        return Ok(false);
    }
    begin(&store, format, 0).await?;
    Ok(true)
}

/// Publish the first epoch. Safe to repeat, since the descriptor fixes its bytes.
async fn begin(store: &Store, format: &Format, epoch: u64) -> Result<()> {
    let catalog = format.genesis();
    let root = upload(store, &catalog).await?;
    let first = Begin {
        uuid: format.uuid.clone(),
        epoch,
        prior: vec![0; 32],
        revision: 0,
        root: root.to_vec(),
    };
    let body = frame::encode(BEGIN, &minicbor::to_vec(&first)?);
    // Another helper may have finished this and already moved on.
    let _ = store.append(&epoch_name(epoch), 0, body.into()).await?;
    Ok(())
}

async fn upload(store: &Store, catalog: &Catalog) -> Result<Digest> {
    let snapshot = catalog.clone();
    let pages = tokio::task::spawn_blocking(move || snapshot.pages()).await?;
    stream::iter(pages.leaves)
        .map(|leaf| async move {
            let (digest, page) = leaf.page();
            store.put_page(&digest, page).await?;
            leaf.mark_stored();
            Ok::<_, anyhow::Error>(())
        })
        .buffer_unordered(32)
        .try_collect::<()>()
        .await?;
    stream::iter(pages.index)
        .map(|(digest, page)| async move { store.put_page(&digest, page).await })
        .buffer_unordered(32)
        .try_collect::<()>()
        .await?;
    Ok(pages.root)
}

async fn load(store: &Store, root: Digest) -> Result<Catalog> {
    let mut level: Vec<(Blob, Digest)> = vec![(Blob::from([]), root)];
    let mut leaves = Vec::new();
    while !level.is_empty() {
        let pages: Vec<_> = stream::iter(level)
            .map(|(bound, digest)| async move {
                let page = store.page(&digest).await?;
                Ok::<_, anyhow::Error>((bound, digest, decode_page(&page, &digest)?))
            })
            .buffered(64)
            .try_collect()
            .await?;
        level = Vec::new();
        for (bound, digest, page) in pages {
            match page {
                Page::Leaf(rows) => leaves.push((bound, digest, rows)),
                Page::Index(children) => {
                    ensure!(
                        children.first().is_some_and(|(first, _)| *first == bound),
                        "checkpoint index is inconsistent"
                    );
                    level.extend(children);
                }
            }
        }
    }
    leaves.sort_by(|a, b| a.0.cmp(&b.0));
    Catalog::from_leaves(leaves)
}

impl Volume {
    /// Open a volume and start its background work, which ends when the last
    /// reference to the volume is dropped.
    pub async fn open(client: AppendClient, name: &str, options: Options) -> Result<Arc<Self>> {
        valid_volume(name)?;
        ensure!(
            options.epoch_batches > 0
                && options.epoch_batches + EPOCH_SLACK <= 3072
                && options.epoch_bytes > 0
                && options.lease >= Duration::from_millis(100)
                && options.transfers > 0,
            "invalid volume options"
        );
        let store = Store::new(client, name, options.transfers, options.deadline);
        let length = store
            .length("super")
            .await?
            .with_context(|| format!("volume {name} does not exist"))?;
        ensure!(length <= 4096, "invalid volume descriptor");
        let body = store.read("super", 0..length).await?;
        let (kind, payload) = frame::decode(&body)?;
        ensure!(kind == FORMAT, "invalid volume descriptor");
        let format: Format = minicbor::decode(payload)?;
        ensure!(format.major == 1, "unsupported volume format");
        let state = Self::recover(&store, &format).await?;
        let mut session = [0; 8];
        getrandom::fill(&mut session)?;
        let volume = Arc::new_cyclic(|this| Self {
            this: this.clone(),
            runtime: runtime::Handle::current(),
            name: name.to_owned(),
            format,
            session: u64::from_be_bytes(session).max(1),
            store,
            cache: Cache::new(options.cache_bytes),
            revisions: watch::Sender::new(state.revision),
            state: RwLock::new(state),
            probe: tokio::sync::Mutex::new(()),
            probes: AtomicU64::new(0),
            confirmed: AtomicU64::new(0),
            fresh_at: Mutex::new(None),
            grants: Grants::new(options.grant),
            grant: Arc::default(),
            lent: Lent::default(),
            queue: Mutex::default(),
            opens: Mutex::default(),
            lease: AtomicU64::new(0),
            joined: AtomicBool::new(false),
            yielding: AtomicBool::new(false),
            damaged: AtomicBool::new(false),
            reap: Notify::new(),
            dirty: crate::data::Dirty::new(options.dirty_bytes),
            small: Mutex::default(),
            leases: Mutex::default(),
            stats: Stats::default(),
            options,
        });
        volume.catch_up().await?;
        volume.submit(Op::Renew).await?;
        volume.joined.store(true, Ordering::SeqCst);
        tokio::spawn(Self::lease_loop(Arc::downgrade(&volume)));
        tokio::spawn(Self::grant_loop(Arc::downgrade(&volume)));
        Ok(volume)
    }

    /// Find the newest epoch with few probes, then load its checkpoint.
    async fn recover(store: &Store, format: &Format) -> Result<State> {
        if store.length(&epoch_name(0)).await?.is_none() {
            begin(store, format, 0).await?;
        }
        let (mut low, mut step) = (0u64, 1);
        while store.length(&epoch_name(low + step)).await?.is_some() {
            low += step;
            step *= 2;
        }
        let mut high = low + step;
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            if store.length(&epoch_name(middle)).await?.is_some() {
                low = middle;
            } else {
                high = middle;
            }
        }
        let name = epoch_name(low);
        let head = store.read(&name, 0..HEADER as u64).await?;
        let size = u32::from_be_bytes(head[12..16].try_into().unwrap());
        ensure!(size <= 4096, "invalid first journal frame");
        let length = (HEADER + size as usize + frame::TRAILER) as u64;
        let first = store.read(&name, 0..length).await?;
        let (kind, payload) = frame::decode(&first)?;
        let begin: Begin = minicbor::decode(payload)?;
        ensure!(
            kind == BEGIN && begin.uuid == format.uuid && begin.epoch == low,
            "journal epoch {low} does not belong to this volume"
        );
        if low > 0 {
            let name = epoch_name(low - 1);
            let end = store
                .length(&name)
                .await?
                .context("missing journal epoch")?;
            let size = store.read(&name, end - 4..end).await?;
            let size = u64::from(u32::from_be_bytes(size[..].try_into().unwrap()));
            ensure!(size <= end.min(4096), "journal epoch is not sealed");
            let last = store.read(&name, end - size..end).await?;
            let (kind, payload) = frame::decode(&last)?;
            ensure!(kind == SEAL, "journal epoch is not sealed");
            let seal: Seal = minicbor::decode(payload)?;
            ensure!(
                begin.prior == frame::digest(&last)
                    && begin.root == seal.root
                    && begin.revision == seal.revision,
                "journal epochs are inconsistent"
            );
        }
        let catalog = load(store, begin.root.as_slice().try_into()?).await?;
        Ok(State {
            catalog,
            revision: begin.revision,
            epoch: low,
            tail: length,
            batches: 0,
            sealed: None,
        })
    }

    pub fn state(&self) -> parking_lot::RwLockReadGuard<'_, State> {
        self.state.read()
    }

    pub fn healthy(&self) -> Res<()> {
        if self.damaged.load(Ordering::Relaxed) {
            return fail(libc::EIO);
        }
        Ok(())
    }

    /// The current journal epoch and the bytes replayed from it.
    pub fn position(&self) -> (u64, u64) {
        let state = self.state.read();
        (state.epoch, state.tail)
    }

    pub fn revision(&self) -> u64 {
        self.state.read().revision
    }

    /// Bring the replica up to a journal position sampled after this call
    /// began. Concurrent callers share one probe.
    pub async fn refresh(&self) -> Res<()> {
        self.refresh_for(&[]).await
    }

    /// Like `refresh`, for a caller that reads only these inodes and the
    /// entries of these directories.
    pub(crate) async fn refresh_for(&self, inodes: &[u64]) -> Res<()> {
        self.healthy()?;
        let limit = self.options.max_staleness;
        if !limit.is_zero() && self.fresh_at.lock().is_some_and(|at| at.elapsed() < limit) {
            return Ok(());
        }
        self.confirm(inodes).await
    }

    /// Like `refresh_for`, ignoring the staleness allowance.
    async fn confirm(&self, inodes: &[u64]) -> Res<()> {
        if self.granted() {
            self.grants.settle(inodes).await;
            // The commit may have failed, or taken longer than the term.
            if self.granted() {
                self.grants.used();
                self.stats.granted.fetch_add(1, Ordering::Relaxed);
                return self.healthy();
            }
        }
        let started = Time::now();
        self.synchronize().await?;
        let ask = self.grants.probed(started.elapsed()) && self.joined.load(Ordering::SeqCst);
        if ask && grant::held(&self.state.read().catalog, self.session).is_none() {
            // Nobody waits for the outcome. Later probes ask again.
            let _ = self.enqueue(Op::Grant, self.lease());
        }
        Ok(())
    }

    /// Whether a read grant vouches for the replica right now.
    fn granted(&self) -> bool {
        self.usable(&self.state.read()).is_some()
    }

    fn usable(&self, state: &State) -> Option<Grant> {
        let grant = grant::held(&state.catalog, self.session)?;
        let term = Duration::from_millis(grant.term.into());
        let usable = self.joined.load(Ordering::SeqCst)
            && !self.yielding.load(Ordering::SeqCst)
            && self.grants.complete((state.epoch, state.tail))
            && self.fresh_at.lock().is_some_and(|at| at.elapsed() < term);
        usable.then_some(grant)
    }

    /// Whether attributes read from `state` may differ from what others see.
    pub(crate) fn changing(&self, inodes: &[u64]) -> bool {
        self.grants.changing(inodes)
    }

    /// How long the kernel may keep the attributes that `state` holds for this
    /// inode. The caller must have refreshed the replica for its request.
    pub(crate) fn lend(&self, state: &State, ino: u64) -> Duration {
        if !self.lends() {
            return Duration::ZERO;
        }
        self.lent.record(ino);
        let lendable = self.usable(state).is_some_and(|grant| grant.lent > 0)
            && !self.changing(&[ino])
            && !self.is_dirty(ino);
        if !lendable {
            return Duration::ZERO;
        }
        self.grants.used();
        lend::TERM
    }

    /// Take back the attributes that the kernel has of these inodes.
    pub(crate) async fn recall(&self, inodes: impl IntoIterator<Item = u64>) {
        self.lent.recall(inodes).await;
    }

    /// Whether to lend attributes to the kernel. Writes that are only buffered
    /// change a file without a commit that would recall its attributes.
    fn lends(&self) -> bool {
        self.options.max_staleness.is_zero() && !self.options.writeback && self.lent.connected()
    }

    /// Lend attributes to the kernel that can be recalled like this.
    pub(crate) fn connect_kernel(&self, recall: Option<Recall>) {
        self.lent.connect(recall);
    }

    /// Probe the journal and replay what is new.
    pub async fn synchronize(&self) -> Res<()> {
        let wanted = self.probes.load(Ordering::SeqCst) + 1;
        let _turn = self.probe.lock().await;
        if self.confirmed.load(Ordering::SeqCst) >= wanted {
            return Ok(());
        }
        let probe = self.probes.fetch_add(1, Ordering::SeqCst) + 1;
        let started = Time::now();
        self.stats.probes.fetch_add(1, Ordering::Relaxed);
        self.catch_up().await?;
        self.confirmed.store(probe, Ordering::SeqCst);
        *self.fresh_at.lock() = Some(started);
        self.healthy()
    }

    /// Replay the journal up to its current end.
    async fn catch_up(&self) -> Result<()> {
        loop {
            let (epoch, tail, sealed) = {
                let state = self.state.read();
                (state.epoch, state.tail, state.sealed.clone())
            };
            if let Some(sealed) = sealed {
                self.succeed(epoch, sealed).await?;
                continue;
            }
            let name = epoch_name(epoch);
            let end = self
                .store
                .length(&name)
                .await?
                .context("journal epoch disappeared")?;
            // A concurrent commit can move the replica past this probe.
            if end <= tail {
                ensure!(
                    end == tail || self.state.read().tail > tail,
                    "journal shrank"
                );
                return Ok(());
            }
            let mut offset = tail;
            let mut bytes = Vec::new();
            while offset < end {
                let stop = end.min(offset + 8 * 1024 * 1024);
                bytes.extend_from_slice(&self.store.read(&name, offset..stop).await?);
                offset = stop;
                let mut rest = bytes.as_slice();
                let mut at = offset - rest.len() as u64;
                while let Ok((frame, next)) = frame::split(rest) {
                    self.replay(epoch, at, frame)?;
                    at += frame.len() as u64;
                    rest = next;
                }
                bytes = rest.to_vec();
            }
            ensure!(bytes.is_empty(), "journal ends inside a frame");
            // Another caller may have entered the next epoch meanwhile. Then the
            // end sampled above says nothing about what that one holds.
            let state = self.state.read();
            if state.epoch == epoch && state.sealed.is_none() {
                return Ok(());
            }
        }
    }

    /// Apply one committed frame, unless this position was already passed.
    fn replay(&self, epoch: u64, offset: u64, bytes: &[u8]) -> Result<()> {
        let (kind, payload) = frame::decode(bytes)
            .with_context(|| format!("epoch {epoch} at offset {offset}"))
            .inspect_err(|_| self.damaged.store(true, Ordering::Relaxed))?;
        match kind {
            BATCH => {
                let batch = Batch::decode(payload)?;
                if self.apply(epoch, offset, bytes.len(), &batch)? {
                    self.grants.observe(&batch.edits);
                    if grant::revoked(&self.state.read().catalog, self.session) {
                        self.grant.notify_one();
                    }
                    self.cache_inline(epoch, offset, payload, &batch.edits);
                }
            }
            SEAL => {
                let seal: Seal = minicbor::decode(payload)?;
                self.apply_seal(epoch, offset, bytes, seal)?;
            }
            _ => bail!("unexpected journal frame {kind}"),
        }
        Ok(())
    }

    /// Keep small writes from other gateways, which are likely to be read.
    fn cache_inline(&self, epoch: u64, offset: u64, payload: &[u8], edits: &Edits) {
        let base = offset + HEADER as u64;
        for (key, value) in &edits.rows {
            let Some(value) = value.as_ref().filter(|_| is_extent(key)) else {
                continue;
            };
            let Ok(extent) = Extent::decode(value) else {
                continue;
            };
            let piece = &extent.piece;
            if piece.object != Object::Epoch(epoch) || piece.base < base {
                continue;
            }
            let start = (piece.base - base) as usize;
            if let Some(bytes) = payload.get(start..start + piece.size as usize) {
                self.cache.fill(piece.object, piece.base, bytes);
            }
        }
    }

    fn apply(&self, epoch: u64, offset: u64, length: usize, batch: &Batch) -> Result<bool> {
        let revision = {
            let mut state = self.state.write();
            if (state.epoch, state.tail) != (epoch, offset) {
                return Ok(false);
            }
            ensure!(
                state.sealed.is_none() && batch.base == state.revision,
                "journal revisions are not contiguous"
            );
            batch.edits.apply(&mut state.catalog);
            state.revision += u64::from(batch.count);
            state.tail += length as u64;
            state.batches += 1;
            state.revision
        };
        self.revisions.send_replace(revision);
        Ok(true)
    }

    fn apply_seal(&self, epoch: u64, offset: u64, bytes: &[u8], seal: Seal) -> Result<()> {
        let mut state = self.state.write();
        if (state.epoch, state.tail) != (epoch, offset) {
            return Ok(());
        }
        ensure!(
            seal.uuid == self.format.uuid
                && seal.epoch == epoch
                && seal.tail == offset
                && seal.revision == state.revision,
            "journal seal does not match its epoch"
        );
        state.tail += bytes.len() as u64;
        state.sealed = Some((frame::digest(bytes), seal));
        Ok(())
    }

    /// Enter the epoch after a sealed one, creating it if nobody has.
    async fn succeed(&self, epoch: u64, (digest, seal): (Digest, Seal)) -> Result<()> {
        // Replicas derive checkpoints independently. A different root means
        // this one diverged and must not serve or commit anything more.
        let snapshot = self.state.read().catalog.clone();
        let root = tokio::task::spawn_blocking({
            let snapshot = snapshot.clone();
            move || snapshot.pages().root
        })
        .await?;
        if self.state.read().epoch != epoch {
            return Ok(());
        }
        if root[..] != seal.root[..] {
            self.damaged.store(true, Ordering::Relaxed);
            bail!("replica differs from the checkpoint sealing epoch {epoch}");
        }
        snapshot.mark_stored();
        let next = epoch + 1;
        let begin = Begin {
            uuid: seal.uuid,
            epoch: next,
            prior: digest.to_vec(),
            revision: seal.revision,
            root: seal.root,
        };
        let body = Bytes::from(frame::encode(BEGIN, &minicbor::to_vec(&begin)?));
        let length = body.len() as u64;
        // The bytes are fixed by the seal, so a conflict means another gateway
        // appended this frame under the same ID and the journal moved on.
        if self
            .store
            .append(&epoch_name(next), 0, body.clone())
            .await?
            .is_err()
        {
            let found = self.store.read(&epoch_name(next), 0..length).await?;
            ensure!(found == body, "journal epoch {next} has another origin");
        }
        let mut state = self.state.write();
        if state.epoch == epoch {
            state.epoch = next;
            state.tail = length;
            state.batches = 0;
            state.sealed = None;
        }
        Ok(())
    }

    /// Queue a mutation and wait until it commits or fails.
    pub async fn submit(&self, op: Op) -> Res<Out> {
        self.submit_as(op, self.lease()).await
    }

    /// Submit for a handle that was opened under this lease.
    pub async fn submit_as(&self, op: Op, lease: u64) -> Res<Out> {
        if !self.store.is_local() {
            return self
                .enqueue(op, lease)?
                .await
                .map_err(|_| Errno(libc::EIO))?;
        }
        let (outcome, commits) = self.queue(op, lease)?;
        if let Some(commits) = commits {
            // A commit that never has to wait costs less here than the
            // handover to another thread.
            let mut commits = Box::pin(commits.run(true));
            let _entered = self.runtime.enter();
            // Nothing needs to wake this poll. The new task polls again at once.
            let mut context = task::Context::from_waker(Waker::noop());
            if commits.as_mut().poll(&mut context).is_pending() {
                self.runtime.spawn(commits);
            }
        }
        outcome.await.map_err(|_| Errno(libc::EIO))?
    }

    /// Queue a mutation now. Operations commit in the order they are queued.
    pub fn enqueue(&self, op: Op, lease: u64) -> Res<oneshot::Receiver<Res<Out>>> {
        let (outcome, commits) = self.queue(op, lease)?;
        if let Some(commits) = commits {
            self.runtime.spawn(commits.run(false));
        }
        Ok(outcome)
    }

    /// The caller must run what this returns, or nothing commits.
    fn queue(&self, op: Op, lease: u64) -> Res<(oneshot::Receiver<Res<Out>>, Option<Commits>)> {
        self.healthy()?;
        let (done, outcome) = oneshot::channel();
        let mut queue = self.queue.lock();
        queue.waiting.push_back(Pending { op, lease, done });
        let commits = if queue.running {
            None
        } else {
            self.this.upgrade().map(Commits)
        };
        queue.running = true;
        Ok((outcome, commits))
    }

    /// The current lease term. Handles opened in an earlier term are stale.
    pub fn lease(&self) -> u64 {
        self.lease.load(Ordering::SeqCst)
    }

    async fn commit(&self, batch: Vec<Pending>) {
        // A batch that publishes nothing has no append to prove its results
        // current. This is the last position that a separate probe confirmed.
        let mut settled = None;
        let mut pause = Duration::from_micros(250);
        let results = loop {
            let evaluated = {
                let state = self.state.read();
                if state.sealed.is_some()
                    || state.batches >= self.options.epoch_batches + EPOCH_SLACK
                {
                    None
                } else {
                    Some(self.evaluate(&state, &batch))
                }
            };
            let Some(((epoch, offset), step)) = evaluated else {
                let sealed = self.state.read().sealed.is_some();
                let result = if sealed {
                    self.catch_up().await
                } else {
                    self.rotate().await
                };
                if let Err(error) = result {
                    tracing::error!("journal unavailable: {error:#}");
                    break vec![fail(libc::EIO); batch.len()];
                }
                continue;
            };
            match step {
                Step::Unchanged(results, side) => {
                    if settled == Some((epoch, offset)) {
                        self.finish(side);
                        break results;
                    }
                    if let Err(error) = self.confirm(&[]).await {
                        break vec![Err(error); batch.len()];
                    }
                    settled = Some((epoch, offset));
                }
                Step::Wait(time) => {
                    // Holders usually give up their grants at once.
                    tokio::time::sleep(time.min(pause)).await;
                    pause = (pause * 2).min(Duration::from_millis(3));
                    if let Err(error) = self.catch_up().await {
                        tracing::error!("journal unavailable: {error:#}");
                        break vec![fail(libc::EIO); batch.len()];
                    }
                }
                Step::Revoke(changes) => {
                    if let Err(error) = self.publish(epoch, offset, &changes, &[]).await {
                        break vec![Err(error); batch.len()];
                    }
                }
                Step::Publish(changes, inline, results, side) => {
                    match self.publish(epoch, offset, &changes, &inline).await {
                        Ok(true) => {
                            self.finish(side);
                            break results;
                        }
                        Ok(false) => {}
                        Err(error) => break vec![Err(error); batch.len()],
                    }
                }
            }
        };
        self.stats
            .operations
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        for (pending, result) in batch.into_iter().zip(results) {
            let _ = pending.done.send(result);
        }
    }

    /// Append a batch at the position it was evaluated at, and apply it. False
    /// means that the journal had moved on, and the replica now has too.
    async fn publish(
        &self,
        epoch: u64,
        offset: u64,
        changes: &Batch,
        inline: &[Bytes],
    ) -> Res<bool> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| Errno(libc::EIO))?;
        let body = Bytes::from(changes.encode(&nonce, inline));
        let length = body.len();
        let _mark = self.grants.commit(&changes.edits);
        // From here on, reads of what this changes wait for the mark to go.
        self.recall(changed_inodes(&changes.edits)).await;
        let started = Time::now();
        match self.store.append(&epoch_name(epoch), offset, body).await {
            Ok(Ok(())) => {
                let granted = grant::granted_by(&changes.edits, self.session);
                if granted {
                    // It is not idle before its first read.
                    self.grants.used();
                }
                if let Err(error) = self.apply(epoch, offset, length, changes) {
                    self.damaged.store(true, Ordering::Relaxed);
                    tracing::error!("{error:#}");
                    return fail(libc::EIO);
                }
                let mut base = offset + HEADER as u64 + 4;
                for bytes in inline {
                    self.cache.fill(Object::Epoch(epoch), base, bytes);
                    base += bytes.len() as u64;
                }
                *self.fresh_at.lock() = Some(started);
                self.stats.batches.fetch_add(1, Ordering::Relaxed);
                if granted {
                    self.grant.notify_one();
                }
                Ok(true)
            }
            Ok(Err(Conflict)) => {
                self.stats.conflicts.fetch_add(1, Ordering::Relaxed);
                self.catch_up().await.map_err(|error| {
                    tracing::error!("could not read the journal: {error:#}");
                    Errno(libc::EIO)
                })?;
                Ok(false)
            }
            Err(error) => {
                // The batch may or may not have committed. The next reader
                // will find out, but these callers cannot be told.
                self.grants.lose((epoch, offset));
                tracing::error!("commit outcome unknown: {error:#}");
                fail(store::errno(&error))
            }
        }
    }

    fn finish(&self, side: Side) {
        if side.revoked {
            self.lease.fetch_add(1, Ordering::SeqCst);
            tracing::warn!("lease expired: open files and locks on this gateway were revoked");
        }
        if side.orphaned {
            self.reap.notify_one();
        }
    }

    /// Work out what to do at the replica's position to complete `batch`.
    fn evaluate(&self, state: &State, batch: &[Pending]) -> ((u64, u64), Step) {
        let position = (state.epoch, state.tail);
        let open = |ino: u64| self.opens.lock().contains_key(&ino);
        let mut context = OpContext {
            now: now(),
            revision: state.revision,
            session: self.session,
            open: &open,
            grant: self.grants.wanted(self.lends()),
            max_bytes: self.format.max_bytes,
            max_inodes: self.format.max_inodes,
            epoch: state.epoch,
            inline_base: state.tail + HEADER as u64 + 4,
            inline: Vec::new(),
            inline_len: 0,
            orphaned: false,
        };
        let mut txn = Txn::new(&state.catalog);
        let mut lease = self.lease();
        let revoked =
            self.joined.load(Ordering::SeqCst) && txn.get(&session_key(self.session)).is_none();
        if revoked {
            // Another gateway fenced this session. Handles from the old lease
            // must fail before the session can hold anything again.
            lease += 1;
            let _ = Op::Renew.eval(&mut txn, &mut context);
        }
        let mut results = Vec::with_capacity(batch.len());
        for pending in batch {
            if pending.op.leased() && pending.lease != lease {
                results.push(fail(libc::ESTALE));
                continue;
            }
            let point = txn.savepoint();
            let inline = (context.inline.len(), context.inline_len);
            let result = pending.op.eval(&mut txn, &mut context);
            if result.is_err() {
                txn.rollback(point);
                context.inline.truncate(inline.0);
                context.inline_len = inline.1;
            } else {
                context.revision += 1;
            }
            results.push(result);
        }
        let side = Side {
            revoked,
            orphaned: context.orphaned,
        };
        let mut edits = txn.finish();
        if edits.is_empty() {
            return (position, Step::Unchanged(results, side));
        }
        let count = (context.revision - state.revision) as u32;
        if grant::visible(&edits) {
            match self.grants.demand(&state.catalog, self.session) {
                Demand::Delete(keys) => edits.rows.extend(keys.into_iter().map(|key| (key, None))),
                Demand::Wait(time) => return (position, Step::Wait(time)),
                Demand::Revoke(revocation) => {
                    let batch = Batch {
                        base: state.revision,
                        count: 1,
                        edits: revocation,
                    };
                    return (position, Step::Revoke(batch));
                }
            }
        }
        let batch = Batch {
            base: state.revision,
            count: count.max(1),
            edits,
        };
        (
            position,
            Step::Publish(batch, context.inline, results, side),
        )
    }

    /// Seal the current epoch with a checkpoint and begin the next.
    async fn rotate(&self) -> Result<()> {
        let epoch = self.state.read().epoch;
        loop {
            let (catalog, tail, revision) = {
                let state = self.state.read();
                if state.epoch != epoch || state.sealed.is_some() {
                    break;
                }
                (state.catalog.clone(), state.tail, state.revision)
            };
            let root = upload(&self.store, &catalog).await?;
            let seal = Seal {
                uuid: self.format.uuid.clone(),
                epoch,
                tail,
                revision,
                root: root.to_vec(),
            };
            let body = frame::encode(SEAL, &minicbor::to_vec(&seal)?);
            match self
                .store
                .append(&epoch_name(epoch), tail, body.clone().into())
                .await?
            {
                Ok(()) => self.apply_seal(epoch, tail, &body, seal)?,
                Err(Conflict) => self.catch_up().await?,
            }
        }
        self.catch_up().await
    }

    /// Note that a file is open here, so that unlinking keeps its contents.
    /// Keep an inode after its last name is gone. Returns whether something
    /// else here already does.
    pub(crate) fn retain(&self, ino: u64) -> bool {
        let mut opens = self.opens.lock();
        let count = opens.entry(ino).or_default();
        *count += 1;
        *count > 1
    }

    /// Whether handles from this lease term are still valid.
    pub fn holds(&self, lease: u64) -> bool {
        self.lease() == lease && self.registered()
    }

    pub(crate) fn registered(&self) -> bool {
        let key = session_key(self.session);
        self.state.read().catalog.get(&key).is_some()
    }

    pub(crate) fn release(&self, ino: u64) {
        let mut opens = self.opens.lock();
        if let Some(count) = opens.get_mut(&ino) {
            *count -= 1;
            if *count == 0 {
                opens.remove(&ino);
                drop(opens);
                if self.state.read().catalog.get(&orphan_key(ino)).is_some() {
                    self.reap.notify_one();
                }
            }
        }
    }

    async fn lease_loop(volume: Weak<Self>) {
        let Some(period) = volume.upgrade().map(|v| v.options.lease / 3) else {
            return;
        };
        let mut renew = Instant::now() + period;
        let mut expire = Instant::now();
        let mut flush = Instant::now();
        loop {
            // Wait without keeping the volume alive.
            tokio::time::sleep(Duration::from_millis(50).min(period / 4)).await;
            let Some(volume) = volume.upgrade() else {
                return;
            };
            if flush.elapsed() >= Duration::from_millis(500) {
                flush = Instant::now();
                volume.flush_idle().await;
            }
            if Instant::now() >= renew {
                renew = Instant::now() + period;
                if let Err(error) = volume.submit(Op::Renew).await {
                    tracing::warn!("could not renew the lease: {error}");
                }
                volume.fence_expired().await;
                let (low, high) = orphans();
                let waiting = volume
                    .state
                    .read()
                    .catalog
                    .range(&low, &high)
                    .next()
                    .is_some();
                if waiting {
                    volume.reap.notify_one();
                }
                if Instant::now() >= expire {
                    expire = Instant::now() + RECEIPT_LIFETIME / 10;
                    let before = now() - RECEIPT_LIFETIME.as_nanos() as i64;
                    let _ = volume.submit(Op::ExpireReceipts { before }).await;
                }
            }
            let notified = tokio::time::timeout(Duration::ZERO, volume.reap.notified()).await;
            if notified.is_ok() {
                let _ = volume.submit(Op::Reap).await;
            }
        }
    }

    /// Look after this gateway's grant: keep the replica confirmed while the
    /// kernel relies on it, and give the grant up when it is idle or revoked.
    async fn grant_loop(volume: Weak<Self>) {
        loop {
            let Some(this) = volume.upgrade() else {
                return;
            };
            let grant = {
                let state = this.state.read();
                let row = state.catalog.get(&grant_key(this.session));
                row.and_then(|row| decode::<Grant>(row).ok())
            };
            let pause = match grant {
                None => Duration::from_secs(1),
                Some(grant) if grant.revoked || this.grants.idle() => {
                    this.yielding.store(true, Ordering::SeqCst);
                    this.lent.recall_all().await;
                    let _ = this.submit(Op::Yield { always: true }).await;
                    this.yielding.store(false, Ordering::SeqCst);
                    Duration::from_millis(1)
                }
                Some(grant) => {
                    let started = Instant::now();
                    if this.fresh_at.lock().is_none_or(|at| at.elapsed() >= WATCH) {
                        let _ = this.synchronize().await;
                    }
                    let term = Duration::from_millis(grant.term.into());
                    (started.elapsed() * 8).max(WATCH).min(term / 2)
                }
            };
            // Wait without keeping the volume alive.
            let changed = this.grant.clone();
            drop(this);
            let _ = tokio::time::timeout(pause, changed.notified()).await;
        }
    }

    /// Fence sessions whose record this gateway has seen unchanged for a full
    /// lease. The fence takes effect only if the record is still the same.
    async fn fence_expired(&self) {
        let mut expired = Vec::new();
        {
            let state = self.state.read();
            let mut leases = self.leases.lock();
            let (low, high) = sessions();
            let mut current = HashMap::new();
            for (key, value) in state.catalog.range(&low, &high) {
                let (id, Ok(session)) = (key_id(key), decode::<Session>(value)) else {
                    continue;
                };
                if id == self.session {
                    continue;
                }
                let since = match leases.get(&id) {
                    Some((seen, since)) if *seen == session => *since,
                    _ => Instant::now(),
                };
                if since.elapsed() >= self.options.lease {
                    expired.push((id, session));
                }
                current.insert(id, (session, since));
            }
            *leases = current;
        }
        for (session, seen) in expired {
            tracing::info!("fencing expired session {session:016x}");
            let _ = self.submit(Op::Fence { session, seen }).await;
        }
    }

    /// Give up the lease, so other gateways need not wait for it to expire.
    pub async fn leave(&self) {
        self.joined.store(false, Ordering::SeqCst);
        self.lent.recall_all().await;
        let _ = self.submit(Op::Leave).await;
    }
}

enum Step {
    /// Commit the edits and these inline bytes.
    Publish(Batch, Vec<Bytes>, Vec<Res<Out>>, Side),
    /// There is nothing to commit. The results need a current replica.
    Unchanged(Vec<Res<Out>>, Side),
    /// Revoke the read grants of other gateways, then evaluate again.
    Revoke(Batch),
    /// Revoked grants end after this time. Then evaluate again.
    Wait(Duration),
}

struct Side {
    revoked: bool,
    orphaned: bool,
}

/// Inodes that have new attributes or are deleted. One that had no name left
/// is omitted: nobody can tell when that happens, and the kernel has usually
/// forgotten it.
fn changed_inodes(edits: &Edits) -> impl Iterator<Item = u64> + '_ {
    let reaped = edits.rows.iter().filter(|(key, _)| is_orphan(key));
    let reaped: HashSet<_> = reaped
        .filter(|(_, row)| row.is_none())
        .map(|(key, _)| key_id(key))
        .collect();
    let rows = edits.rows.iter().filter(|(key, _)| is_inode(key));
    rows.filter(move |(key, row)| row.is_some() || !reaped.contains(&key_id(key)))
        .map(|(key, _)| key_id(key))
}

fn is_extent(key: &[u8]) -> bool {
    key.len() == 17 && key[0] == extent_key(0, 0)[0]
}
