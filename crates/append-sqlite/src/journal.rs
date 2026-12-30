//! What a volume stores, and how its state is read back.
//!
//! Every commit is a frame in the volume's journal: the length of a JSON header, the
//! header, and the changed blocks, unless they are in data objects of their own. A
//! journal object holds a fixed number of commits. A checkpoint is a copy of the state
//! after some commit, so that nobody has to read the journal from its beginning.
use crate::{
    hlc::{self, Timestamp},
    map::{Map, Place},
};
use anyhow::{bail, ensure, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::{stream, Stream, StreamExt, TryStreamExt};
use s3_proxy_client::append::{AppendClient, Error};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    future::Future,
    ops::Range,
    pin::pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

pub const BLOCK: usize = 4096;
/// Commits per journal object, below the service's limit of entries per object.
pub const PAGE: u64 = 64;
/// Size of data objects. The service reads and verifies whole records, so larger ones
/// make reads of single pages slow.
pub const PART: usize = 256 * 1024;
/// Largest append, within the service's default limit of 8 MiB.
pub const FRAME: usize = 7 * 1024 * 1024;
/// Entries per object of a list.
const ENTRIES: usize = 1000;

/// Another writer committed first. Nothing of this commit was stored.
#[derive(Debug)]
pub struct Conflict;

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another writer committed first")
    }
}

impl std::error::Error for Conflict {}

/// The object was removed, because no state that is still kept needs it.
#[derive(Debug)]
pub struct Gone;

impl fmt::Display for Gone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("this part of the history is no longer stored")
    }
}

impl std::error::Error for Gone {}

#[derive(Serialize, Deserialize)]
pub struct Format {
    pub version: u32,
    pub parent: Option<(String, u64)>,
    /// The checkpoint that a branch starts from. It is named here and not in the list of
    /// checkpoints because creating this object decides which of several wins a name.
    pub start: Option<Entry>,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// Names the coordinator of a database, through which all changes of the contents go for
/// this long after each time that this was stored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lease {
    pub url: String,
    /// Differs each time that a coordinator takes over.
    pub term: String,
    /// Zero ends the lease.
    pub ms: u64,
    /// The only host from which it can be reached, if it listens at a loopback address.
    #[serde(default, skip_serializing_if = "is_default")]
    pub host: Option<String>,
    /// It is one of the clients. It ends the lease if one that cannot reach it asks for
    /// that. Who knows the term may use it, so nobody has to send it a token.
    #[serde(default, skip_serializing_if = "is_default")]
    pub client: bool,
    /// A commit under this lease can be in the journal for this many milliseconds before
    /// the coordinator knows or looks there.
    #[serde(default, skip_serializing_if = "is_default")]
    pub doubt: u64,
}

/// Precedes the blocks of a commit in the journal.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    pub seq: u64,
    /// The two parts of a hybrid logical timestamp. It grows from commit to commit.
    pub time_ms: u64,
    #[serde(default, skip_serializing_if = "is_default")]
    pub tick: u16,
    pub size: u64,
    /// First block and number of blocks, in the order of the payload.
    #[serde(default, skip_serializing_if = "is_default")]
    pub runs: Vec<(u32, u32)>,
    /// Key prefix of the data objects. Without it, the blocks follow in the journal.
    #[serde(default, skip_serializing_if = "is_default")]
    pub data: Option<String>,
    /// The transactions in this commit.
    #[serde(default, skip_serializing_if = "is_default")]
    pub ids: Vec<String>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub lease: Option<Lease>,
    /// Asks the coordinator with this term to end its lease.
    #[serde(default, skip_serializing_if = "is_default")]
    pub leave: Option<String>,
    /// The host of the writer, unless it does without coordinators.
    #[serde(default, skip_serializing_if = "is_default")]
    pub host: Option<String>,
    /// Maintenance, which leaves the contents of the volume as they were.
    #[serde(default, skip_serializing_if = "is_default")]
    pub upkeep: bool,
    /// States before this position cannot be opened from now on.
    #[serde(default, skip_serializing_if = "is_default")]
    pub floor: Option<u64>,
    /// Objects from before this position are removed, except those in use and `kept`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub collected: Option<u64>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub kept: Vec<String>,
    /// The volume was deleted.
    #[serde(default, skip_serializing_if = "is_default")]
    pub deleted: bool,
}

/// Distinguishes objects in this process, also after they were renumbered.
fn identity() -> u64 {
    identities(1)
}

/// The first of several new ones in a row.
fn identities(count: usize) -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(count as u64, Ordering::Relaxed)
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Object {
    #[serde(skip, default = "identity")]
    pub id: u64,
    pub key: Arc<str>,
    pub length: u32,
    /// The last commit that added to it.
    pub born: u64,
}

/// The contents of a volume after `seq` commits.
#[derive(Clone, Default)]
pub struct State {
    pub seq: u64,
    /// Where the next commit goes in its journal object.
    pub offset: u64,
    pub size: u64,
    pub floor: u64,
    pub collected: u64,
    pub deleted: bool,
    /// Every object that may still exist, whether in use or not.
    pub objects: Vec<Object>,
    pub map: Map,
    /// The position of the checkpoint that this state was read from.
    pub checkpoint: u64,
    /// The position after the last commit that changed the contents.
    pub changed: u64,
    /// The timestamp of the last commit.
    pub hlc: Timestamp,
    /// The coordinator, and when it last said so.
    pub lease: Option<(Lease, Timestamp)>,
}

#[derive(Serialize, Deserialize)]
struct Saved {
    offset: u64,
    size: u64,
    floor: u64,
    collected: u64,
    deleted: bool,
    objects: Vec<Object>,
    #[serde(default)]
    hlc: Timestamp,
    #[serde(default)]
    lease: Option<(Lease, Timestamp)>,
}

/// An entry in the list of a volume's checkpoints.
#[derive(Clone, Serialize, Deserialize)]
pub struct Entry {
    pub seq: u64,
    pub time_ms: u64,
    pub key: String,
}

/// An entry in the list of a volume's branches.
#[derive(Serialize, Deserialize)]
pub struct Branch {
    pub name: String,
    pub seq: u64,
    pub time_ms: u64,
    /// The branch came too late. Replaces an equal entry without this.
    #[serde(default, skip_serializing_if = "is_default")]
    pub cancelled: bool,
}

/// Which state to read.
#[derive(Clone, Copy, Debug)]
pub enum At {
    Latest,
    /// After this many commits.
    Commit(u64),
    /// After the last commit before this time, in milliseconds since 1970.
    Time(u64),
}

impl State {
    /// Apply a commit.
    pub fn apply(&mut self, base: &str, frame: &Frame) {
        let (header, payload) = (&frame.header, frame.head);
        if header.size < self.size {
            self.map.truncate(blocks(header.size));
        }
        self.size = header.size;
        let end = self.offset + frame.bytes.len() as u64;
        let key = page(base, self.seq);
        // Commits of one object need not follow each other in the list.
        let current = self.objects.iter().rposition(|o| *o.key == key);
        let current = current.filter(|_| self.offset > 0).unwrap_or_else(|| {
            self.objects.push(Object {
                id: frame.id,
                key: key.into(),
                length: 0,
                born: 0,
            });
            self.objects.len() - 1
        });
        self.objects[current].length = end as u32;
        self.objects[current].born = self.seq;
        let changed = header.runs.iter().flat_map(|&(first, n)| first..first + n);
        if let Some(data) = &header.data {
            let total = header.runs.iter().map(|r| r.1 as usize).sum::<usize>() * BLOCK;
            for at in (0..total).step_by(PART) {
                let key = format!("{data}-{}", at / PART);
                let length = PART.min(total - at) as u32;
                self.objects.push(Object {
                    id: frame.id + 1 + (at / PART) as u64,
                    key: key.into(),
                    length,
                    born: self.seq,
                });
            }
            let first = self.objects.len() - total.div_ceil(PART);
            for (i, block) in changed.enumerate() {
                let object = (first + i * BLOCK / PART) as u32;
                let offset = (i * BLOCK % PART) as u32;
                self.map.insert(block, Place { object, offset });
            }
        } else {
            for (i, block) in changed.enumerate() {
                let object = current as u32;
                let offset = (self.offset as usize + payload + i * BLOCK) as u32;
                self.map.insert(block, Place { object, offset });
            }
        }
        self.floor = self.floor.max(header.floor.unwrap_or(0));
        self.deleted |= header.deleted;
        if let Some(collected) = header.collected {
            self.collected = self.collected.max(collected);
            let kept: HashSet<&str> = header.kept.iter().map(String::as_str).collect();
            let used = self.used();
            self.retain(|i, object| {
                used.contains(&i) || object.born >= collected || kept.contains(&*object.key)
            });
        }
        self.seq += 1;
        if !header.upkeep {
            self.changed = self.seq;
        }
        // Versions without the logical part wrote what their clock said.
        self.hlc = self.hlc.max(Timestamp::new(header.time_ms, header.tick));
        if let Some(lease) = &header.lease {
            self.lease = (lease.ms > 0).then(|| (lease.clone(), self.hlc));
        }
        self.offset = if self.seq.is_multiple_of(PAGE) {
            0
        } else {
            end
        };
    }

    /// The objects that hold current blocks.
    pub fn used(&self) -> HashSet<u32> {
        self.map.iter().map(|(_, place)| place.object).collect()
    }

    /// Forget objects. Those that hold current blocks must stay.
    pub fn retain(&mut self, keep: impl Fn(u32, &Object) -> bool) {
        let mut renumbered = vec![u32::MAX; self.objects.len()];
        let mut objects = Vec::new();
        for (i, object) in std::mem::take(&mut self.objects).into_iter().enumerate() {
            if keep(i as u32, &object) {
                renumbered[i] = objects.len() as u32;
                objects.push(object);
            }
        }
        self.objects = objects;
        self.map
            .update(|place| place.object = renumbered[place.object as usize]);
    }
}

pub fn blocks(size: u64) -> u32 {
    size.div_ceil(BLOCK as u64) as u32
}

pub fn base(name: &str) -> String {
    format!("sqlite/v1/{name}")
}

pub fn page(base: &str, seq: u64) -> String {
    format!("{base}/journal/{:016x}", seq / PAGE)
}

pub fn unique() -> String {
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).expect("system randomness");
    hex::encode(nonce)
}

/// Repeat a request that is safe to repeat unchanged until its outcome is known.
async fn retry<T, F: Future<Output = Result<T, Error>>>(request: impl Fn() -> F) -> Result<T> {
    let mut attempt = 0;
    loop {
        let error = match request().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        match &error {
            Error::Status(code) => match code.as_u16() {
                409 | 412 => bail!(Conflict),
                410 => bail!(Gone),
                // A full SSD tier makes room as it drains to its bucket.
                408 | 429 | 500.. => {}
                _ => return Err(error.into()),
            },
            Error::Transport(_) | Error::Timeout | Error::Response => {}
            _ => return Err(error.into()),
        }
        if attempt == 7 {
            return Err(error).context("the append service does not answer");
        }
        tokio::time::sleep(Duration::from_millis(20 << attempt)).await;
        attempt += 1;
    }
}

/// Append at an offset, or anywhere. Use an ID only for these bytes.
pub async fn put(
    client: &AppendClient,
    key: &str,
    id: &str,
    body: Bytes,
    offset: Option<u64>,
) -> Result<()> {
    retry(|| client.append(key, id, body.clone(), offset)).await?;
    Ok(())
}

pub async fn get(client: &AppendClient, key: &str, range: Range<u64>) -> Result<Bytes> {
    let bytes = retry(|| client.read_range(key, range.clone())).await;
    bytes.with_context(|| format!("read {key}"))
}

/// Read an object from an offset to its end, or nothing if it is not longer. Returns `None`
/// if there is no such object.
async fn rest(client: &AppendClient, key: &str, start: u64) -> Result<Option<Bytes>> {
    // One request is enough for most, and tells how much there is.
    let first = retry(|| client.read_from(key, start, FRAME)).await;
    let Some((first, end)) = first.with_context(|| format!("read {key}"))? else {
        return Ok(None);
    };
    let from = start + first.len() as u64;
    if from >= end {
        return Ok(Some(first));
    }
    let ranges = (from..end).step_by(FRAME);
    let ranges = ranges.map(|at| get(client, key, at..(at + FRAME as u64).min(end)));
    let mut parts = vec![first];
    let mut others = stream::iter(ranges).buffered(8);
    while let Some(part) = others.try_next().await? {
        parts.push(part);
    }
    Ok(Some(parts.concat().into()))
}

/// Whether the service removes objects at all. It needs `--allow-retire`.
pub async fn retire(client: &AppendClient, key: &str) -> Result<bool> {
    for _ in 0..5 {
        let validator = match client.validator(key).await {
            Ok(tag) => Some(tag),
            Err(Error::Status(code)) if code == 404 => None,
            Err(Error::Status(code)) if code == 410 => return Ok(true),
            Err(error) => return Err(error).context("remove an object"),
        };
        match retry(|| client.retire(key, validator.as_deref())).await {
            Ok(()) => return Ok(true),
            Err(error) if error.is::<Gone>() => return Ok(true),
            Err(error) if error.is::<Conflict>() => {}
            Err(error) => match error.downcast_ref::<Error>() {
                Some(Error::Status(code)) if matches!(code.as_u16(), 400 | 404 | 405) => {
                    return Ok(false)
                }
                _ => return Err(error).context("remove an object"),
            },
        }
    }
    bail!("{key} kept changing while it was removed")
}

/// Add to a list that nobody has to read in one piece.
pub async fn add(client: &AppendClient, list: &str, entry: &impl Serialize) -> Result<()> {
    let mut part = 0;
    let (first, second) = (format!("{list}/0"), format!("{list}/1"));
    let (mut bytes, mut next) =
        tokio::try_join!(rest(client, &first, 0), rest(client, &second, 0))?;
    while next.is_some() {
        part += 1;
        bytes = next;
        next = rest(client, &format!("{list}/{}", part + 1), 0).await?;
    }
    if let Some(bytes) = bytes {
        if bytes.iter().filter(|&&b| b == b'\n').count() >= ENTRIES {
            part += 1;
        }
    }
    let mut line = serde_json::to_vec(entry)?;
    line.push(b'\n');
    let key = format!("{list}/{part}");
    put(client, &key, &unique(), line.into(), None).await
}

pub async fn list<T: DeserializeOwned>(client: &AppendClient, list: &str) -> Result<Vec<T>> {
    let mut entries = Vec::new();
    // Most have one part. The second is read at the same time to see that there is none.
    let parts = (0..).map(|part| async move { rest(client, &format!("{list}/{part}"), 0).await });
    let mut parts = stream::iter(parts).buffered(2);
    while let Some(Some(bytes)) = parts.try_next().await? {
        for line in bytes.split(|&b| b == b'\n').filter(|line| !line.is_empty()) {
            entries.push(serde_json::from_slice(line)?);
        }
    }
    Ok(entries)
}

pub async fn format(client: &AppendClient, base: &str) -> Result<Option<Format>> {
    let Some(bytes) = rest(client, &format!("{base}/format"), 0).await? else {
        return Ok(None);
    };
    let format: Format = serde_json::from_slice(&bytes)?;
    ensure!(format.version == 1, "unknown volume format");
    Ok(Some(format))
}

/// One commit as it is stored.
#[derive(Clone, Debug)]
pub struct Frame {
    pub header: Header,
    /// Where the blocks start in `bytes`, unless they are in data objects.
    pub head: usize,
    pub bytes: Bytes,
    /// Identifies the objects that this adds, so that all states of this process that
    /// include it share what is cached of them.
    id: u64,
}

impl Frame {
    pub fn new(header: Header, head: usize, bytes: Bytes) -> Self {
        let blocks = header.runs.iter().map(|run| run.1 as usize).sum::<usize>();
        let parts = header
            .data
            .as_ref()
            .map_or(0, |_| blocks.div_ceil(PART / BLOCK));
        Self {
            id: identities(1 + parts),
            header,
            head,
            bytes,
        }
    }

    /// The changed blocks, if they are stored in the journal.
    pub fn blocks(&self) -> Option<BTreeMap<u32, Bytes>> {
        let changed = self.header.runs.iter().flat_map(|&(at, n)| at..at + n);
        // Do not keep all of what was read at once in memory for one block.
        let blocks = self.bytes[self.head..].chunks(BLOCK);
        let blocks = blocks.map(Bytes::copy_from_slice);
        (self.header.data.is_none()).then(|| changed.zip(blocks).collect())
    }
}

/// Split a part of the journal into its frames, of which the first is commit `seq`.
pub fn parse(mut bytes: Bytes, mut seq: u64) -> Result<Vec<Frame>> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let head = bytes.get(..8).context("short journal frame")?;
        let head = u64::from_le_bytes(head.try_into()?) as usize;
        let json = bytes.get(8..).and_then(|rest| rest.get(..head));
        let header: Header = serde_json::from_slice(json.context("short journal header")?)?;
        ensure!(header.seq == seq, "journal out of order");
        let blocks = header.runs.iter().map(|r| r.1 as usize);
        let inline = match header.data {
            Some(_) => 0,
            None => blocks.sum::<usize>() * BLOCK,
        };
        let head = 8 + head;
        ensure!(head + inline <= bytes.len(), "short journal payload");
        let bytes = bytes.split_to(head + inline);
        frames.push(Frame::new(header, head, bytes));
        seq += 1;
    }
    Ok(frames)
}

/// Read the commits from this position on, up to the end of the journal object.
pub async fn next(client: &AppendClient, base: &str, seq: u64, offset: u64) -> Result<Vec<Frame>> {
    let bytes = rest(client, &page(base, seq), offset).await?;
    parse(bytes.unwrap_or_default(), seq)
}

/// Read the journal objects from this position on, in order. Several at once, because
/// after a checkpoint there can be many.
fn pages<'a>(
    client: &'a AppendClient,
    base: &'a str,
    seq: u64,
    offset: u64,
) -> impl Stream<Item = Result<Vec<Frame>>> + 'a {
    let starts = (0..).map(move |i| match i {
        0 => (seq, offset),
        _ => ((seq / PAGE + i) * PAGE, 0),
    });
    // The first two tell whether there are more, and whether to read many at once. Where
    // each takes little time, that would only get in the way of others.
    let started = Instant::now();
    let read = move |(seq, offset)| next(client, base, seq, offset);
    let few = stream::iter(starts.clone().take(2)).map(read).buffered(2);
    let more = stream::once(async move {
        let slow = started.elapsed() > Duration::from_millis(60);
        let window = if slow { 8 } else { 1 };
        stream::iter(starts.skip(2)).map(read).buffered(window)
    });
    few.chain(more.flatten())
}

/// Read the commits after `state`. Returns whether any changed the contents.
pub async fn replay(client: &AppendClient, base: &str, state: &mut State, at: At) -> Result<bool> {
    let changed = state.changed;
    let mut pages = pin!(pages(client, base, state.seq, state.offset));
    loop {
        if matches!(at, At::Commit(end) if state.seq >= end) {
            break;
        }
        let frames = pages.next().await.expect("there is no last page")?;
        for frame in &frames {
            let header = &frame.header;
            let late = match at {
                At::Latest => false,
                At::Commit(end) => state.seq >= end,
                At::Time(end) => header.time_ms > end,
            };
            if late {
                return Ok(state.changed != changed);
            }
            state.apply(base, frame);
        }
        if frames.is_empty() || !state.seq.is_multiple_of(PAGE) {
            break;
        }
    }
    hlc::observe(state.hlc);
    Ok(state.changed != changed)
}

/// Store one commit at this position. Also returns the hosts of others who tried to commit
/// meanwhile and were refused, as far as the append service knows. A failure other than [`Conflict`] leaves open
/// whether it was stored.
pub async fn publish(
    client: &AppendClient,
    base: &str,
    (seq, offset): (u64, u64),
    header: Header,
    contents: &BTreeMap<u32, Bytes>,
    inline: usize,
    // Called just before the commit itself is sent.
    sending: impl FnOnce(),
) -> Result<(Frame, Vec<String>)> {
    let id = unique();
    let mut changed: Vec<(u32, u32)> = Vec::new();
    for &block in contents.keys() {
        match changed.last_mut() {
            Some((first, n)) if *first + *n == block => *n += 1,
            _ => changed.push((block, 1)),
        }
    }
    let separate = contents.len() * BLOCK > inline;
    let data = format!("{base}/data/{id}");
    let time = hlc::next();
    let header = Header {
        seq,
        time_ms: time.ms(),
        tick: time.tick(),
        runs: changed,
        data: separate.then(|| data.clone()),
        ..header
    };
    let mut frame = vec![0; 8];
    serde_json::to_writer(&mut frame, &header)?;
    let head = frame.len();
    frame[..8].copy_from_slice(&(head as u64 - 8).to_le_bytes());
    let blocks: Vec<&Bytes> = contents.values().collect();
    let mut parts = Vec::new();
    if separate {
        for (i, part) in blocks.chunks(PART / BLOCK).enumerate() {
            let mut bytes = BytesMut::with_capacity(PART);
            part.iter().for_each(|block| bytes.extend_from_slice(block));
            parts.push((format!("{data}-{i}"), bytes.freeze()));
        }
    } else {
        blocks
            .iter()
            .for_each(|block| frame.extend_from_slice(block));
    }
    ensure!(
        frame.len() <= FRAME,
        "too many scattered pages in one transaction"
    );
    let uploads = parts.clone().into_iter().map(|(key, part)| {
        let client = client.clone();
        async move { put(&client, &key, "payload", part, Some(0)).await }
    });
    stream::iter(uploads)
        .buffer_unordered(32)
        .try_collect::<()>()
        .await?;
    let bytes = Bytes::from(frame);
    sending();
    let (key, party) = (page(base, seq), header.host.as_deref());
    let result = retry(|| client.append_from(&key, &id, bytes.clone(), Some(offset), party)).await;
    let refused = match result {
        Ok(reply) => reply.refused,
        Err(error) => {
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
    };
    Ok((Frame::new(header, head, bytes), refused))
}

pub async fn checkpoints(client: &AppendClient, base: &str) -> Result<Vec<Entry>> {
    let found = find_checkpoints(client, base).await?;
    Ok(found.unwrap_or_default())
}

/// The checkpoints of a volume, or `None` if it does not exist.
async fn find_checkpoints(client: &AppendClient, base: &str) -> Result<Option<Vec<Entry>>> {
    let name = format!("{base}/checkpoints");
    let (format, entries) = tokio::try_join!(format(client, base), list(client, &name))?;
    let mut entries: Vec<Entry> = entries;
    let Some(format) = format else {
        return Ok(None);
    };
    entries.extend(format.start);
    entries.sort_by_key(|entry| entry.seq);
    Ok(Some(entries))
}

/// Read a state, without checking that it is still kept.
async fn load_once(client: &AppendClient, base: &str, at: At) -> Result<Option<State>> {
    let Some(entries) = find_checkpoints(client, base).await? else {
        return Ok(None);
    };
    let entry = entries.iter().rfind(|entry| match at {
        At::Latest => true,
        At::Commit(seq) => entry.seq <= seq,
        At::Time(time) => entry.time_ms <= time,
    });
    let mut state = match entry {
        Some(entry) => restore(client, entry).await?,
        None => State::default(),
    };
    replay(client, base, &mut state, at).await?;
    if let At::Commit(seq) = at {
        ensure!(state.seq == seq, "there is no commit {seq} yet");
    }
    Ok(Some(state))
}

/// Read a state of a volume. Fails with [`Gone`] if it is no longer kept.
pub async fn load(client: &AppendClient, base: &str, at: At) -> Result<State> {
    let state = find(client, base, at).await?;
    state.context("there is no such database")
}

/// Like `load`, but returns `None` if there is no such volume.
pub async fn find(client: &AppendClient, base: &str, at: At) -> Result<Option<State>> {
    let mut attempt = 0;
    loop {
        match load_once(client, base, at).await {
            // Maintenance can remove an old checkpoint while it is being read.
            Err(error) if error.is::<Gone>() && attempt < 3 => attempt += 1,
            result => return result,
        }
    }
}

async fn restore(client: &AppendClient, entry: &Entry) -> Result<State> {
    let bytes = rest(client, &entry.key, 0).await?;
    let bytes = bytes.context("missing checkpoint")?;
    let head = bytes.get(..8).context("short checkpoint")?;
    let head = u64::from_le_bytes(head.try_into()?) as usize;
    let json = bytes.get(8..).and_then(|rest| rest.get(..head));
    let saved: Saved = serde_json::from_slice(json.context("short checkpoint")?)?;
    let word = |c: &[u8]| u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
    let (rows, rest) = bytes[8 + head..].as_chunks::<12>();
    ensure!(rest.is_empty(), "short checkpoint");
    let mut map = Map::default();
    for row in rows {
        let (object, offset) = (word(&row[4..8]), word(&row[8..]));
        map.insert(word(&row[..4]), Place { object, offset });
    }
    Ok(State {
        seq: entry.seq,
        offset: saved.offset,
        size: saved.size,
        floor: saved.floor,
        collected: saved.collected,
        deleted: saved.deleted,
        objects: saved.objects,
        map,
        checkpoint: entry.seq,
        changed: entry.seq,
        hlc: saved.hlc,
        lease: saved.lease,
    })
}

/// Store a checkpoint of a state for others to start from.
pub async fn save(client: &AppendClient, base: &str, state: &State) -> Result<()> {
    let entry = upload(client, base, state).await?;
    add(client, &format!("{base}/checkpoints"), &entry).await
}

/// Store a checkpoint that nobody knows of yet.
pub async fn upload(client: &AppendClient, base: &str, state: &State) -> Result<Entry> {
    let saved = Saved {
        offset: state.offset,
        size: state.size,
        floor: state.floor,
        collected: state.collected,
        deleted: state.deleted,
        objects: state.objects.clone(),
        hlc: state.hlc,
        lease: state.lease.clone(),
    };
    let mut bytes = vec![0; 8];
    serde_json::to_writer(&mut bytes, &saved)?;
    let head = bytes.len() as u64 - 8;
    bytes[..8].copy_from_slice(&head.to_le_bytes());
    for (block, place) in state.map.iter() {
        for word in [block, place.object, place.offset] {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }
    let bytes = Bytes::from(bytes);
    let key = format!("{base}/checkpoint/{:016x}-{}", state.seq, unique());
    for at in (0..bytes.len()).step_by(FRAME) {
        let part = bytes.slice(at..(at + FRAME).min(bytes.len()));
        put(client, &key, &at.to_string(), part, Some(at as u64)).await?;
    }
    Ok(Entry {
        seq: state.seq,
        time_ms: hlc::next().ms(),
        key,
    })
}
