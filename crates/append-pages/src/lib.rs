//! Prototype of a branchable page volume on the append service.
//!
//! A volume is a journal of commits. Writes stay in memory until `flush`, which
//! publishes all of them with one conditional append, whatever their number. So a
//! flush is atomic, a crash leaves exactly the state of some flush, and a writer
//! that lost ownership cannot publish. A branch is a new journal that names a
//! position in its parent's.
//!
//! Not here yet: space reclamation, compaction of scattered pages, and an index
//! that does not have to fit in memory.
#[cfg(target_os = "linux")]
pub mod disk;
pub mod sqlite;

use anyhow::{bail, ensure, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::{stream, StreamExt, TryStreamExt};
pub use s3_proxy_client::append::AppendClient;
use s3_proxy_client::append::Error;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

pub const BLOCK: usize = 4096;
/// Commits per journal object, below the service's limit of entries per object.
const PAGE: u64 = 64;
const INLINE: usize = 256 * 1024;
/// Size of data objects. The service reads and verifies whole records, so larger ones
/// make reads of single pages slow.
const PART: usize = 256 * 1024;
/// Largest append, within the service's default limit of 8 MiB.
const FRAME: usize = 7 * 1024 * 1024;
const CHUNK: u32 = 128 * 1024;
/// Commits between two checkpoints of the block map.
const CHECKPOINT: u64 = 1024;

/// Another writer committed first. Nothing of this commit was stored.
#[derive(Debug)]
pub struct Conflict;

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another writer committed to this volume first")
    }
}

impl std::error::Error for Conflict {}

#[derive(Clone, Serialize, Deserialize)]
struct Format {
    version: u32,
    parent: Option<(String, u64)>,
}

/// Precedes the payload of a commit in the journal, after its length.
#[derive(Serialize, Deserialize)]
struct Header {
    /// Absent in a claim, which takes whatever position it gets.
    seq: Option<u64>,
    /// The writer that owns the volume from here on.
    claim: Option<String>,
    time_ms: u64,
    /// Absent in a claim, which changes nothing.
    size: Option<u64>,
    /// First block and number of blocks, in the order of the payload.
    runs: Vec<(u32, u32)>,
    /// Key prefix of the payload's objects. The payload follows here if absent.
    data: Option<String>,
}

#[derive(Clone, Copy)]
struct Place {
    object: u32,
    offset: u32,
}

#[derive(Clone, Serialize, Deserialize)]
struct Object {
    key: String,
    length: u32,
}

/// The contents of a volume after `seq` commits.
#[derive(Clone, Default)]
struct State {
    seq: u64,
    /// Where the next commit goes in its journal object.
    offset: u64,
    size: u64,
    owner: Option<String>,
    objects: Vec<Object>,
    map: BTreeMap<u32, Place>,
}

impl State {
    fn object(&mut self, key: String, length: u32) -> u32 {
        if let Some(last) = self.objects.last_mut().filter(|last| last.key == key) {
            last.length = length;
        } else {
            self.objects.push(Object { key, length });
        }
        self.objects.len() as u32 - 1
    }

    /// Apply a commit whose frame of `frame` bytes has its payload at `payload`.
    fn apply(&mut self, base: &str, header: &Header, payload: usize, frame: usize) {
        if let Some(size) = header.size {
            if size < self.size {
                self.map.split_off(&(size.div_ceil(BLOCK as u64) as u32));
            }
            self.size = size;
        }
        if header.claim.is_some() {
            self.owner.clone_from(&header.claim);
        }
        let blocks = header.runs.iter().flat_map(|&(first, n)| first..first + n);
        if let Some(data) = &header.data {
            let total = header.runs.iter().map(|r| r.1 as usize).sum::<usize>() * BLOCK;
            let mut object = 0;
            for (i, block) in blocks.enumerate() {
                let at = i * BLOCK;
                if at.is_multiple_of(PART) {
                    let length = PART.min(total - at) as u32;
                    object = self.object(format!("{data}-{}", at / PART), length);
                }
                let offset = (at % PART) as u32;
                self.map.insert(block, Place { object, offset });
            }
        } else if !header.runs.is_empty() {
            let end = self.offset + frame as u64;
            let object = self.object(page(base, self.seq), end as u32);
            for (i, block) in blocks.enumerate() {
                let offset = (self.offset as usize + payload + i * BLOCK) as u32;
                self.map.insert(block, Place { object, offset });
            }
        }
        self.seq += 1;
        self.offset = if self.seq.is_multiple_of(PAGE) {
            0
        } else {
            self.offset + frame as u64
        };
    }
}

fn base(name: &str) -> String {
    format!("pages/v1/{name}")
}

fn page(base: &str, seq: u64) -> String {
    format!("{base}/journal/{:016x}", seq / PAGE)
}

async fn put(
    client: &AppendClient,
    key: &str,
    id: &str,
    body: Bytes,
    offset: Option<u64>,
) -> Result<()> {
    // The outcome of a failed request is unknown. Repeating it unchanged is safe.
    let mut attempt = 0;
    loop {
        let error = match client.append(key, id, body.clone(), offset).await {
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        match &error {
            Error::Status(code) if matches!(code.as_u16(), 409 | 412) => bail!(Conflict),
            Error::Status(code) if !code.is_server_error() && code.as_u16() != 429 => {
                return Err(error.into())
            }
            _ if attempt == 6 => return Err(error).context("append"),
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(20 << attempt)).await;
        attempt += 1;
    }
}

async fn get(client: &AppendClient, key: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
    let mut attempt = 0;
    loop {
        match client.read_range(key, range.clone()).await {
            Ok(bytes) => return Ok(bytes),
            Err(error) if attempt == 4 => return Err(error).with_context(|| format!("read {key}")),
            Err(_) => tokio::time::sleep(Duration::from_millis(20 << attempt)).await,
        }
        attempt += 1;
    }
}

/// Read the commits after `state`, up to but without `end`.
async fn replay(client: &AppendClient, base: &str, state: &mut State, end: u64) -> Result<()> {
    while state.seq < end {
        let key = page(base, state.seq);
        let length = client.length(&key).await?.unwrap_or(0);
        if length <= state.offset {
            return Ok(());
        }
        let start = state.offset;
        let bytes = get(client, &key, start..length).await?;
        let mut rest = bytes.as_ref();
        while !rest.is_empty() && state.seq < end {
            let head = rest.get(..8).context("short journal frame")?;
            let head = u64::from_le_bytes(head.try_into()?) as usize;
            let json = rest.get(8..8 + head).context("short journal header")?;
            let header: Header = serde_json::from_slice(json)?;
            ensure!(
                header.seq.is_none_or(|seq| seq == state.seq),
                "journal out of order"
            );
            let blocks: usize = header.runs.iter().map(|r| r.1 as usize).sum();
            let inline = if header.data.is_none() {
                blocks * BLOCK
            } else {
                0
            };
            let frame = 8 + head + inline;
            rest = rest.get(frame..).context("short journal payload")?;
            state.apply(base, &header, 8 + head, frame);
            if state.offset == 0 {
                // A claim that came after the last commit of this object has no effect.
                break;
            }
        }
        if !state.seq.is_multiple_of(PAGE) {
            return Ok(());
        }
    }
    Ok(())
}

/// Displace the current writer, even one that is committing all the time. Its next
/// commit then expects the wrong offset.
async fn claim(client: &AppendClient, base: &str, writer: &str, state: &mut State) -> Result<()> {
    for attempt in 0..100 {
        let header = Header {
            seq: None,
            claim: Some(writer.to_owned()),
            time_ms: now()?,
            size: None,
            runs: Vec::new(),
            data: None,
        };
        let mut frame = vec![0; 8];
        serde_json::to_writer(&mut frame, &header)?;
        let head = frame.len() as u64 - 8;
        frame[..8].copy_from_slice(&head.to_le_bytes());
        let id = format!("{writer}-claim-{attempt}");
        let key = page(base, state.seq);
        put(client, &key, &id, frame.into(), None).await?;
        replay(client, base, state, u64::MAX).await?;
        if state.owner.as_deref() == Some(writer) {
            return Ok(());
        }
    }
    bail!("could not take over the volume")
}

fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64)
}

async fn format(client: &AppendClient, base: &str) -> Result<Format> {
    let key = format!("{base}/format");
    let length = client.length(&key).await?.context("no such volume")?;
    let format: Format = serde_json::from_slice(&get(client, &key, 0..length).await?)?;
    ensure!(format.version == 1, "unknown volume format");
    Ok(format)
}

/// The state after `end` commits, or the latest.
async fn load(client: &AppendClient, name: &str, end: Option<u64>) -> Result<State> {
    // A volume's own checkpoints cover its ancestors, so stop at the first one found.
    let limit = end.unwrap_or(u64::MAX);
    let mut chain = vec![(base(name), limit)];
    let mut state = loop {
        let (base, limit) = chain.last().unwrap().clone();
        if let Some(state) = checkpoint(client, &base, limit).await? {
            break state;
        }
        match format(client, &base).await?.parent {
            Some((parent, seq)) => chain.push((self::base(&parent), seq.min(limit))),
            None => break State::default(),
        }
    };
    while let Some((base, limit)) = chain.pop() {
        replay(client, &base, &mut state, limit).await?;
        if !chain.is_empty() {
            ensure!(state.seq == limit, "parent ends before the branch");
            state.offset = 0;
        }
    }
    ensure!(
        end.is_none_or(|end| state.seq == end),
        "no such position in volume"
    );
    Ok(state)
}

async fn checkpoint(client: &AppendClient, base: &str, limit: u64) -> Result<Option<State>> {
    let log = format!("{base}/index/log");
    let Some(length) = client.length(&log).await? else {
        return Ok(None);
    };
    let seqs = get(client, &log, 0..length).await?;
    let seq = seqs
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
        .rfind(|&seq| seq <= limit);
    let Some(seq) = seq else { return Ok(None) };
    let key = format!("{base}/index/{seq:016x}");
    let length = client.length(&key).await?.context("missing checkpoint")?;
    let ranges = (0..length).step_by(FRAME).map(|at| {
        let end = (at + FRAME as u64).min(length);
        get(client, &key, at..end)
    });
    let parts: Vec<Bytes> = stream::iter(ranges).buffered(8).try_collect().await?;
    let bytes = parts.concat();
    let head = u64::from_le_bytes(bytes[..8].try_into()?) as usize;
    let (offset, size, objects) = serde_json::from_slice(&bytes[8..8 + head])?;
    let word = |c: &[u8]| u32::from_le_bytes(c.try_into().unwrap());
    let map = bytes[8 + head..].chunks_exact(12).map(|c| {
        let (object, offset) = (word(&c[4..8]), word(&c[8..]));
        (word(&c[..4]), Place { object, offset })
    });
    let map = map.collect();
    Ok(Some(State {
        seq,
        offset,
        size,
        owner: None,
        objects,
        map,
    }))
}

async fn save(client: AppendClient, base: String, writer: String, state: State) -> Result<()> {
    // The writer ID keeps a displaced writer from mixing its bytes with the owner's.
    let mut bytes = vec![0; 8];
    serde_json::to_writer(&mut bytes, &(state.offset, state.size, &state.objects))?;
    let head = bytes.len() as u64 - 8;
    bytes[..8].copy_from_slice(&head.to_le_bytes());
    for (block, place) in &state.map {
        for word in [*block, place.object, place.offset] {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }
    let bytes = Bytes::from(bytes);
    let key = format!("{base}/index/{:016x}", state.seq);
    for at in (0..bytes.len()).step_by(FRAME) {
        let part = bytes.slice(at..(at + FRAME).min(bytes.len()));
        put(
            &client,
            &key,
            &format!("{writer}-{at}"),
            part,
            Some(at as u64),
        )
        .await?;
    }
    let log = format!("{base}/index/log");
    let end = client.length(&log).await?.unwrap_or(0);
    let seq = Bytes::copy_from_slice(&state.seq.to_le_bytes());
    put(
        &client,
        &log,
        &format!("{writer}-{}", state.seq),
        seq,
        Some(end),
    )
    .await
}

/// Bounded map that forgets its oldest entries.
struct Cache<K> {
    limit: usize,
    used: usize,
    entries: HashMap<K, Bytes>,
    order: VecDeque<K>,
}

impl<K: Copy + Eq + std::hash::Hash> Cache<K> {
    fn new(limit: usize) -> Self {
        let (entries, order) = Default::default();
        Self {
            limit,
            used: 0,
            entries,
            order,
        }
    }

    fn insert(&mut self, key: K, bytes: Bytes) {
        self.used += bytes.len();
        match self.entries.insert(key, bytes) {
            Some(old) => self.used -= old.len(),
            None => self.order.push_back(key),
        }
        while self.used > self.limit {
            let Some(key) = self.order.pop_front() else {
                break;
            };
            self.used -= self.entries.remove(&key).map_or(0, |b| b.len());
        }
    }
}

struct Inner {
    state: State,
    /// Written since the last flush began, and the size to publish with it.
    dirty: BTreeMap<u32, Bytes>,
    /// Being published.
    flushing: BTreeMap<u32, Bytes>,
    size: u64,
    failed: Option<String>,
}

#[derive(Default)]
pub struct Stats {
    pub commits: AtomicU64,
    pub bytes: AtomicU64,
    pub fetches: AtomicU64,
    pub fetched: AtomicU64,
}

/// An open volume. Its methods block and may be called from any thread that is
/// not running Tokio tasks.
pub struct Volume {
    runtime: Handle,
    client: AppendClient,
    base: String,
    writer: String,
    /// A failed commit makes the volume unusable, as a disk must not go on after one.
    exclusive: bool,
    inner: Mutex<Inner>,
    commit: Mutex<()>,
    blocks: Mutex<Cache<(u32, u32)>>,
    chunks: Mutex<Cache<(u32, u32)>>,
    pub stats: Stats,
}

fn unique() -> String {
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).expect("system randomness");
    hex::encode(nonce)
}

fn check_name(name: &str) -> Result<()> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || b"_-".contains(&b);
    ensure!(
        (1..=128).contains(&name.len()) && name.bytes().all(valid),
        "a volume name has 1-128 ASCII letters, digits, underscores and hyphens"
    );
    Ok(())
}

async fn create_with(client: &AppendClient, name: &str, format: &Format) -> Result<()> {
    check_name(name)?;
    let body = serde_json::to_vec(format)?.into();
    let key = format!("{}/format", base(name));
    put(client, &key, &unique(), body, Some(0))
        .await
        .context("could not create the volume. Does it exist?")
}

/// Create an empty volume. Fails if the name is taken.
pub async fn create(client: &AppendClient, name: &str) -> Result<()> {
    create_with(
        client,
        name,
        &Format {
            version: 1,
            parent: None,
        },
    )
    .await
}

/// Create a volume that starts with the contents of another after `at` commits, or
/// its latest. Copies no data. Returns the position.
pub async fn branch(client: &AppendClient, from: &str, name: &str, at: Option<u64>) -> Result<u64> {
    let seq = load(client, from, at).await?.seq;
    let parent = Some((from.to_owned(), seq));
    create_with(client, name, &Format { version: 1, parent }).await?;
    Ok(seq)
}

impl Volume {
    /// Open the latest state. With `exclusive`, displace the previous writer: its next
    /// flush fails. Without, writers compete and `flush` can return [`Conflict`].
    pub fn open(
        runtime: Handle,
        client: AppendClient,
        name: &str,
        exclusive: bool,
        cache: usize,
    ) -> Result<Self> {
        check_name(name)?;
        let writer = unique();
        let state = runtime.block_on(async {
            let mut state = load(&client, name, None).await?;
            if exclusive {
                claim(&client, &base(name), &writer, &mut state).await?;
            }
            anyhow::Ok(state)
        })?;
        Ok(Self {
            runtime,
            client,
            base: base(name),
            writer,
            exclusive,
            inner: Mutex::new(Inner {
                size: state.size,
                state,
                dirty: BTreeMap::new(),
                flushing: BTreeMap::new(),
                failed: None,
            }),
            commit: Mutex::new(()),
            blocks: Mutex::new(Cache::new(cache / 2)),
            chunks: Mutex::new(Cache::new(cache / 2)),
            stats: Stats::default(),
        })
    }

    pub fn size(&self) -> u64 {
        self.inner.lock().unwrap().size
    }

    /// The number of commits, which names this state for `branch`.
    pub fn position(&self) -> u64 {
        self.inner.lock().unwrap().state.seq
    }

    pub fn set_size(&self, size: u64) -> Result<()> {
        let old = self.size();
        if size < old && !size.is_multiple_of(BLOCK as u64) {
            // Clear the rest of the last block, in case the file grows again.
            let rest = (old - size).min(BLOCK as u64 - size % BLOCK as u64);
            self.write_at(size, &vec![0; rest as usize])?;
        }
        let mut inner = self.inner.lock().unwrap();
        if size < old {
            let end = size.div_ceil(BLOCK as u64) as u32;
            // Blocks still in the map vanish when the smaller size is published. If the
            // file grows again before that, they must read as zeros.
            let stale: Vec<u32> = inner.state.map.range(end..).map(|(&b, _)| b).collect();
            inner.dirty.split_off(&end);
            for block in stale {
                inner.dirty.insert(block, Bytes::from_static(&[0; BLOCK]));
            }
        }
        inner.size = size;
        Ok(())
    }

    /// Read bytes. Those past the end or never written are zeros.
    pub fn read_at(&self, offset: u64, output: &mut [u8]) -> Result<()> {
        output.fill(0);
        let end = offset + output.len() as u64;
        let mut wanted = Vec::new();
        let mut objects = HashMap::new();
        {
            let inner = self.inner.lock().unwrap();
            if let Some(failed) = &inner.failed {
                bail!("{failed}");
            }
            let cache = self.blocks.lock().unwrap();
            for block in (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64) {
                let start = block * BLOCK as u64;
                let from = offset.max(start);
                let source =
                    (from - start) as usize..(end.min(start + BLOCK as u64) - start) as usize;
                let target = (from - offset) as usize;
                let block = block as u32;
                let place = inner.state.map.get(&block);
                let bytes = inner
                    .dirty
                    .get(&block)
                    .or_else(|| inner.flushing.get(&block))
                    .or_else(|| place.and_then(|p| cache.entries.get(&(p.object, p.offset))));
                if let Some(bytes) = bytes {
                    output[target..target + source.len()].copy_from_slice(&bytes[source]);
                } else if let Some(place) = place {
                    let object = &inner.state.objects[place.object as usize];
                    objects
                        .entry(place.object)
                        .or_insert_with(|| object.clone());
                    wanted.push((
                        place.object,
                        place.offset + source.start as u32,
                        target,
                        source.len(),
                    ));
                }
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        // Split what is missing at the chunks in which objects are fetched.
        let mut pieces: BTreeMap<(u32, u32), Vec<(usize, usize, usize)>> = BTreeMap::new();
        for (object, mut at, mut target, mut length) in wanted {
            while length > 0 {
                let n = length.min((CHUNK - at % CHUNK) as usize);
                let piece = ((at % CHUNK) as usize, target, n);
                pieces.entry((object, at / CHUNK)).or_default().push(piece);
                (at, target, length) = (at + n as u32, target + n, length - n);
            }
        }
        let mut missing = Vec::new();
        for (key, pieces) in pieces {
            let need = pieces.iter().map(|p| p.0 + p.2).max().unwrap();
            // The chunk of a growing journal object can have been cached when shorter.
            let cached = self.chunks.lock().unwrap().entries.get(&key).cloned();
            match cached.filter(|bytes| bytes.len() >= need) {
                Some(bytes) => copy(&bytes, &pieces, output),
                None => missing.push((key, pieces)),
            }
        }
        let fetch = stream::iter(missing.into_iter().map(|(key, pieces)| {
            let object = &objects[&key.0];
            let start = u64::from(key.1) * u64::from(CHUNK);
            let end = u64::from(object.length).min(start + u64::from(CHUNK));
            async move {
                let bytes = get(&self.client, &object.key, start..end).await?;
                Ok::<_, anyhow::Error>((key, pieces, bytes))
            }
        }));
        let fetched: Vec<_> = self
            .runtime
            .block_on(fetch.buffer_unordered(16).try_collect())?;
        for (key, pieces, bytes) in fetched {
            self.stats.fetches.fetch_add(1, Ordering::Relaxed);
            self.stats
                .fetched
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            copy(&bytes, &pieces, output);
            self.chunks.lock().unwrap().insert(key, bytes);
        }
        Ok(())
    }

    /// Write into memory. Only `flush` makes it durable. Returns the bytes not flushed.
    pub fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<usize> {
        let end = offset + bytes.len() as u64;
        ensure!(
            end.div_ceil(BLOCK as u64) <= u32::MAX.into(),
            "volume too large"
        );
        let mut blocks = Vec::with_capacity(bytes.len() / BLOCK + 2);
        for block in (offset / BLOCK as u64)..end.div_ceil(BLOCK as u64) {
            let start = block * BLOCK as u64;
            let (from, to) = (offset.max(start), end.min(start + BLOCK as u64));
            let source = &bytes[(from - offset) as usize..(to - offset) as usize];
            let contents = if source.len() == BLOCK {
                Bytes::copy_from_slice(source)
            } else {
                let mut whole = vec![0; BLOCK];
                self.read_at(start, &mut whole)?;
                whole[(from - start) as usize..(to - start) as usize].copy_from_slice(source);
                whole.into()
            };
            blocks.push((block as u32, contents));
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(failed) = &inner.failed {
            bail!("{failed}");
        }
        inner.dirty.extend(blocks);
        inner.size = inner.size.max(end);
        Ok(inner.dirty.len() * BLOCK)
    }

    /// Publish everything written before this call in one atomic commit.
    pub fn flush(&self) -> Result<()> {
        // Callers that wait here find their writes published by the one before them.
        let _turn = self.commit.lock().unwrap();
        let (blocks, size) = {
            let mut inner = self.inner.lock().unwrap();
            if let Some(failed) = &inner.failed {
                bail!("{failed}");
            }
            if inner.dirty.is_empty() && inner.size == inner.state.size {
                return Ok(());
            }
            let mut blocks = std::mem::take(&mut inner.dirty);
            blocks.split_off(&(inner.size.div_ceil(BLOCK as u64) as u32));
            inner.flushing = blocks.clone();
            (blocks, inner.size)
        };
        let result = self.publish(blocks, size);
        if let Err(error) = &result {
            let mut inner = self.inner.lock().unwrap();
            inner.flushing.clear();
            // After a conflict nothing was stored, so competing writers can go on from
            // the new state. After anything else the outcome is unknown.
            if self.exclusive || !error.is::<Conflict>() {
                inner.failed = Some(format!("volume stopped: {error:#}"));
            }
        }
        result
    }

    fn publish(&self, blocks: BTreeMap<u32, Bytes>, size: u64) -> Result<()> {
        let (seq, offset) = {
            let inner = self.inner.lock().unwrap();
            (inner.state.seq, inner.state.offset)
        };
        let mut runs: Vec<(u32, u32)> = Vec::new();
        let mut payload = BytesMut::with_capacity(blocks.len() * BLOCK);
        for (&block, bytes) in &blocks {
            match runs.last_mut() {
                Some((first, n)) if *first + *n == block => *n += 1,
                _ => runs.push((block, 1)),
            }
            payload.extend_from_slice(bytes);
        }
        let payload = payload.freeze();
        let inline = payload.len() <= INLINE;
        let data = (!inline).then(|| format!("{}/data/{}/{seq:x}", self.base, self.writer));
        let header = Header {
            seq: Some(seq),
            claim: None,
            time_ms: now()?,
            size: Some(size),
            runs,
            data,
        };
        let mut frame = vec![0; 8];
        serde_json::to_writer(&mut frame, &header)?;
        let head = frame.len();
        frame[..8].copy_from_slice(&(head as u64 - 8).to_le_bytes());
        if inline {
            frame.extend_from_slice(&payload);
        }
        ensure!(
            frame.len() <= FRAME,
            "too many separate pages in one commit"
        );
        let length = frame.len();
        let id = format!("{}-{seq:x}", self.writer);
        self.runtime.block_on(async {
            if let Some(data) = &header.data {
                let parts = (0..payload.len()).step_by(PART).map(|at| {
                    let part = payload.slice(at..(at + PART).min(payload.len()));
                    let key = format!("{data}-{}", at / PART);
                    async move { put(&self.client, &key, "payload", part, Some(0)).await }
                });
                let parts = stream::iter(parts).buffer_unordered(32);
                parts.try_collect::<()>().await?;
            }
            put(
                &self.client,
                &page(&self.base, seq),
                &id,
                frame.into(),
                Some(offset),
            )
            .await
        })?;
        self.stats.commits.fetch_add(1, Ordering::Relaxed);
        self.stats.bytes.fetch_add(
            (length + if inline { 0 } else { payload.len() }) as u64,
            Ordering::Relaxed,
        );
        let mut inner = self.inner.lock().unwrap();
        inner.state.apply(&self.base, &header, head, length);
        let mut cache = self.blocks.lock().unwrap();
        for (block, bytes) in blocks {
            let place = inner.state.map[&block];
            cache.insert((place.object, place.offset), bytes);
        }
        drop(cache);
        inner.flushing.clear();
        if inner.state.seq.is_multiple_of(CHECKPOINT) {
            let state = inner.state.clone();
            let (client, base) = (self.client.clone(), self.base.clone());
            let writer = self.writer.clone();
            // Opening replays more commits if this fails. Nothing else depends on it.
            self.runtime.spawn(async move {
                if let Err(error) = save(client, base, writer, state).await {
                    eprintln!("could not save a checkpoint: {error:#}");
                }
            });
        }
        Ok(())
    }

    /// Store the block map so that the next open does not have to replay the journal.
    pub fn checkpoint(&self) -> Result<()> {
        let state = self.inner.lock().unwrap().state.clone();
        let (client, base) = (self.client.clone(), self.base.clone());
        self.runtime
            .block_on(save(client, base, self.writer.clone(), state))
    }

    /// Forget unflushed writes and follow the commits of other writers.
    pub fn refresh(&self) -> Result<()> {
        let _turn = self.commit.lock().unwrap();
        // A clone of the map would cost more than most refreshes, so move it.
        let mut state = {
            let mut inner = self.inner.lock().unwrap();
            inner.dirty.clear();
            std::mem::take(&mut inner.state)
        };
        let result = self
            .runtime
            .block_on(replay(&self.client, &self.base, &mut state, u64::MAX));
        let mut inner = self.inner.lock().unwrap();
        inner.size = state.size;
        inner.state = state;
        result
    }
}

fn copy(bytes: &[u8], pieces: &[(usize, usize, usize)], output: &mut [u8]) {
    for &(at, target, n) in pieces {
        output[target..target + n].copy_from_slice(&bytes[at..at + n]);
    }
}
