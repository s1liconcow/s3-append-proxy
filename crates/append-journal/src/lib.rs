//! Paged append streams with a single conditional publication point per commit.
mod checkpoint;
pub use checkpoint::{Checkpoint, Cut, Reservation};

use anyhow::{bail, ensure, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use futures::{stream, StreamExt, TryStreamExt};
use s3_proxy_client::append::{AppendClient, AppendReply, Error};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    ops::Range,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

// These are on-storage format constants. A full part always has exactly this
// many frames, so advancing to the next object never needs a second CAS.
const FRAMES_PER_PART: u64 = 128;
const INLINE: usize = 256 * 1024;
const CHUNK: usize = 1024 * 1024;
/// Bounds how much one frame of a damaged part can ask a collector to retire.
const MAX_TRACKED: u64 = 64 << 30;
/// How long an append service may take to elect a leader.
const ELECTION: Duration = Duration::from_secs(30);
const HEADER: usize = 4 + 1 + 8 + 16 + 32;
const MAGIC: &[u8; 4] = b"RJL1";
const CLAIM: u8 = 0;
const DATA: u8 = 1;
const BLOB: u8 = 2;
const RESERVE_BLOB: u8 = 3;
const RESERVE_SNAPSHOT: u8 = 4;

#[derive(Default)]
struct Cursor {
    part: u64,
    frames: u64,
    offset: u64,
}

impl Cursor {
    fn advance(&mut self, bytes: usize) -> Result<()> {
        self.offset = self
            .offset
            .checked_add(bytes as u64)
            .context("journal offset overflow")?;
        self.frames += 1;
        if self.frames == FRAMES_PER_PART {
            self.part = self.part.checked_add(1).context("journal part overflow")?;
            self.frames = 0;
            self.offset = 0;
        }
        Ok(())
    }
}

struct Endpoints {
    clients: Vec<AppendClient>,
    preferred: AtomicUsize,
    /// How long to repeat a request while the service has no leader.
    election: Duration,
}

pub struct Journal {
    endpoints: Endpoints,
    prefix: String,
    cursor: Cursor,
    /// Highest superseded checkpoint this handle has seen fully collected.
    collected: u64,
}

impl Journal {
    pub fn new(clients: Vec<AppendClient>, namespace: &str, name: &str) -> Result<Self> {
        ensure!(
            !clients.is_empty(),
            "at least one append endpoint is required"
        );
        ensure!(
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
            "journal name must be 1 to 128 ASCII letters, digits, dots, underscores or dashes"
        );
        // Several endpoints are the voters of one service, which elect a new
        // leader when they lose theirs.
        let election = if clients.len() > 1 {
            ELECTION
        } else {
            Duration::ZERO
        };
        Ok(Self {
            endpoints: Endpoints {
                clients,
                preferred: AtomicUsize::new(0),
                election,
            },
            prefix: format!("{namespace}/{name}"),
            cursor: Cursor::default(),
            collected: 0,
        })
    }

    /// Wait for a leader of the append service. A service in this process can be
    /// one of its voters, and giving up would take that voter from the others.
    pub fn wait_for_leader(mut self) -> Self {
        self.endpoints.election = ELECTION;
        self
    }

    fn part_key(&self, part: u64) -> String {
        format!("{}/log/{part:016x}", self.prefix)
    }

    fn chunk_key(&self, id: &[u8], index: u64) -> String {
        format!("{}/blob/{}/{index:016x}", self.prefix, hex::encode(id))
    }

    /// The part that receives the next commit.
    pub fn part(&self) -> u64 {
        self.cursor.part
    }

    /// Check the first part of a new cursor before choosing create or reopen.
    pub async fn exists(&self) -> Result<bool> {
        Ok(self
            .length(&self.part_key(self.cursor.part))
            .await?
            .is_some())
    }

    async fn length(&self, key: &str) -> Result<Option<u64>> {
        Ok(retry(&self.endpoints, |c| c.length(key)).await?)
    }

    async fn range(&self, key: &str, start: u64, end: u64) -> Result<Bytes> {
        Ok(retry(&self.endpoints, |c| c.read_range(key, start..end)).await?)
    }

    pub async fn commit(&mut self, data: &[u8]) -> Result<()> {
        self.commit_data(data, false).await
    }

    /// Record chunk allocations before staging data for a collectible journal.
    pub async fn commit_tracked(&mut self, data: &[u8]) -> Result<()> {
        self.commit_data(data, true).await
    }

    async fn commit_data(&mut self, data: &[u8], track: bool) -> Result<()> {
        let inline = if data.len() <= INLINE { data } else { &[] };
        let mut frame = Vec::with_capacity(HEADER + inline.len());
        let id = write_header(&mut frame, data)?;
        frame.extend_from_slice(inline);
        let chunk = |range: Range<usize>| Bytes::copy_from_slice(&data[range]);
        self.publish(&id, frame.into(), data.len(), chunk, track)
            .await
    }

    /// Commit a prepared group and record its chunk allocations.
    pub async fn commit_group(&mut self, group: Group) -> Result<()> {
        let Group { id, mut frame } = group;
        let length = frame.len() - HEADER;
        let payload = frame.slice(HEADER..);
        if length > INLINE {
            frame.truncate(HEADER);
        }
        self.publish(&id, frame, length, |range| payload.slice(range), true)
            .await
    }

    async fn publish(
        &mut self,
        id: &[u8; 16],
        frame: Bytes,
        length: usize,
        chunk: impl Fn(Range<usize>) -> Bytes,
        track: bool,
    ) -> Result<()> {
        if length > INLINE {
            if track {
                ensure!(length as u64 <= MAX_TRACKED, "journal group is too big");
                self.reserve(RESERVE_BLOB, length as u64, id).await?;
            }
            let journal = &*self;
            let chunk = &chunk;
            stream::iter((0..length).step_by(CHUNK).enumerate())
                .map(|(i, start)| async move {
                    let key = journal.chunk_key(id, i as u64);
                    let bytes = chunk(start..length.min(start + CHUNK));
                    post(&journal.endpoints, &key, id, 0, bytes).await?;
                    Ok::<_, anyhow::Error>(())
                })
                .buffer_unordered(4)
                .try_collect::<()>()
                .await?;
        }
        // Only this CAS publishes the flush, including when payload chunks
        // were staged successfully by a writer that subsequently crashed.
        self.append_frame(id, frame).await
    }

    async fn reserve(&mut self, kind: u8, bytes: u64, allocation: &[u8; 16]) -> Result<()> {
        let mut frame = Vec::from(MAGIC.as_slice());
        frame.push(kind);
        frame.extend_from_slice(&bytes.to_be_bytes());
        frame.extend_from_slice(allocation);
        frame.extend_from_slice(&Sha256::digest([]));
        // The reservation and the subsequent publication can share a page.
        // They have distinct append intents.
        let mut request = [0; 16];
        getrandom::fill(&mut request)?;
        self.append_frame(&request, frame.into()).await
    }

    async fn append_frame(&mut self, id: &[u8; 16], frame: Bytes) -> Result<()> {
        let size = frame.len();
        let receipt = post(
            &self.endpoints,
            &self.part_key(self.cursor.part),
            id,
            self.cursor.offset,
            frame,
        )
        .await?;
        ensure!(
            receipt.receipt.generation == self.cursor.frames + 1,
            "unexpected journal generation"
        );
        self.cursor.advance(size)
    }

    pub async fn claim(&mut self) -> Result<()> {
        self.commit(&[])
            .await
            .context("could not claim journal for this primary")
    }

    /// Replay the validated stream before the caller approves taking over its cursor.
    pub async fn recover(&mut self, output: &mut impl Write) -> Result<()> {
        self.replay(output, false).await
    }

    /// A creator may crash after reserving its first large group. Resume at
    /// that cursor only if no bootstrap payload has ever been published.
    pub async fn resume_creation(&mut self) -> Result<()> {
        self.replay(&mut std::io::sink(), true).await
    }

    async fn replay(&mut self, output: &mut impl Write, require_empty: bool) -> Result<()> {
        loop {
            let part = self.cursor.part;
            let key = self.part_key(part);
            let Some(end) = self.length(&key).await? else {
                break;
            };
            ensure!(
                end > 0 && end <= FRAMES_PER_PART * (HEADER + INLINE) as u64,
                "invalid journal part length"
            );
            let mut read = 0;
            let mut buffer = BytesMut::new();
            while read < end {
                let next = end.min(read + CHUNK as u64);
                buffer.extend_from_slice(&self.range(&key, read, next).await?);
                read = next;
                while buffer.len() >= HEADER {
                    ensure!(
                        self.cursor.part == part,
                        "extra records in a sealed journal part"
                    );
                    let (kind, length, stored) = frame_layout(&buffer)?;
                    ensure!(
                        !require_empty || !matches!(kind, DATA | BLOB),
                        "gateway journal already exists"
                    );
                    if buffer.len() < HEADER + stored {
                        break;
                    }
                    let payload = &buffer[HEADER..HEADER + stored];
                    let mut hash = Sha256::new();
                    if kind == BLOB {
                        let id = &buffer[13..29];
                        let mut chunks = stream::iter(0..length.div_ceil(CHUNK as u64))
                            .map(|i| {
                                let n = (length - i * CHUNK as u64).min(CHUNK as u64);
                                let key = self.chunk_key(id, i);
                                let journal = &*self;
                                async move { journal.range(&key, 0, n).await }
                            })
                            .buffered(4);
                        while let Some(chunk) = chunks.try_next().await? {
                            hash.update(&chunk);
                            output.write_all(&chunk)?;
                        }
                    } else {
                        hash.update(payload);
                        output.write_all(payload)?;
                    }
                    ensure!(
                        hash.finalize()[..] == buffer[29..HEADER],
                        "journal checksum mismatch"
                    );
                    buffer.advance(HEADER + stored);
                    self.cursor.advance(HEADER + stored)?;
                }
            }
            ensure!(buffer.is_empty(), "incomplete journal frame");
            if self.cursor.part == part {
                break;
            }
        }
        Ok(output.flush()?)
    }
}

/// A payload that is ready to be committed, with its checksum.
pub struct Group {
    id: [u8; 16],
    /// The header and the payload, also when they are stored apart.
    frame: Bytes,
}

impl Group {
    /// Read a payload of `length` bytes that starts with `prefix`.
    pub fn read(prefix: &[u8], length: usize, input: &mut impl Read) -> Result<Self> {
        ensure!(
            length != 0 && prefix.len() <= length,
            "invalid journal group"
        );
        let mut frame = vec![0; HEADER + length];
        let payload = &mut frame[HEADER..];
        payload[..prefix.len()].copy_from_slice(prefix);
        input.read_exact(&mut payload[prefix.len()..])?;
        let mut header = Vec::with_capacity(HEADER);
        let id = write_header(&mut header, payload)?;
        frame[..HEADER].copy_from_slice(&header);
        Ok(Self {
            id,
            frame: frame.into(),
        })
    }
}

/// Start the frame that publishes `data` under a new intent, which this returns.
fn write_header(frame: &mut Vec<u8>, data: &[u8]) -> Result<[u8; 16]> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).context("cannot allocate journal intent")?;
    frame.extend_from_slice(MAGIC);
    frame.push(match data.len() {
        0 => CLAIM,
        1..=INLINE => DATA,
        _ => BLOB,
    });
    frame.extend_from_slice(&(data.len() as u64).to_be_bytes());
    frame.extend_from_slice(&id);
    frame.extend_from_slice(&Sha256::digest(data));
    Ok(id)
}

fn frame_layout(header: &[u8]) -> Result<(u8, u64, usize)> {
    ensure!(
        header.len() >= HEADER && &header[..4] == MAGIC,
        "unknown or truncated journal header"
    );
    let kind = header[4];
    let length = u64::from_be_bytes(header[5..13].try_into()?);
    let stored = match kind {
        CLAIM if length == 0 => 0,
        DATA if (1..=INLINE as u64).contains(&length) => length as usize,
        RESERVE_SNAPSHOT if length > 0 => 0,
        RESERVE_BLOB | BLOB if length > INLINE as u64 && length <= isize::MAX as u64 => 0,
        _ => bail!("invalid journal frame"),
    };
    Ok((kind, length, stored))
}

async fn post(
    endpoints: &Endpoints,
    key: &str,
    id: &[u8; 16],
    offset: u64,
    data: Bytes,
) -> Result<AppendReply> {
    let intent = hex::encode(id);
    retry(endpoints, |client| {
        client.append(key, &intent, data.clone(), Some(offset))
    })
    .await
    .map_err(|error| match error {
        Error::Status(status) if status.as_u16() == 409 => {
            anyhow::anyhow!("journal offset conflict: another primary advanced this database")
        }
        other => anyhow::Error::new(other).context("append did not return a valid receipt"),
    })
}

async fn retry<'a, T, F, Fut>(endpoints: &'a Endpoints, mut request: F) -> Result<T, Error>
where
    F: FnMut(&'a AppendClient) -> Fut,
    Fut: std::future::Future<Output = Result<T, Error>>,
{
    let clients = &endpoints.clients;
    let start = endpoints.preferred.load(Ordering::Relaxed);
    let attempts = if clients.len() == 1 {
        3
    } else {
        clients.len().max(8)
    };
    let started = Instant::now();
    // A dead voter refuses connections while the others elect a leader.
    let mut leaderless = false;
    for attempt in 0.. {
        let index = (start + attempt) % clients.len();
        match request(&clients[index]).await {
            Ok(value) => {
                endpoints.preferred.store(index, Ordering::Relaxed);
                return Ok(value);
            }
            Err(error) => {
                let transient = match &error {
                    Error::Status(status) => {
                        matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
                    }
                    Error::Timeout | Error::Transport(_) | Error::Response => true,
                    _ => false,
                };
                leaderless |= matches!(&error, Error::Status(status) if status.as_u16() == 503);
                let last = attempt + 1 >= attempts
                    && !(leaderless && started.elapsed() < endpoints.election);
                if !transient || last {
                    return Err(error);
                }
                tokio::time::sleep(Duration::from_millis(25 << attempt.min(5))).await;
            }
        }
    }
    unreachable!()
}
