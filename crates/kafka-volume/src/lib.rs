//! A write-through volume for the Kafka broker and KRaft metadata directories.
//! The Kafka protocol and POSIX filesystem semantics stay in their respective
//! upstream implementations. Only the block persistence layer changes.
mod index;
mod journal;
#[cfg(all(target_os = "linux", not(test)))]
mod plugin;

use anyhow::{anyhow, ensure, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::{stream, StreamExt, TryStreamExt};
use index::{Blob, Change, Index, ReadPart, Record, BATCH_BYTES, BATCH_OPS, INLINE_LIMIT};
use journal::Journal;
use s3_proxy_client::append::AppendClient;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{timeout_at, Instant},
};

struct Cache {
    limit: usize,
    used: usize,
    entries: HashMap<u64, Bytes>,
    order: VecDeque<u64>,
}

impl Cache {
    fn insert(&mut self, sequence: u64, bytes: Bytes) {
        if bytes.is_empty() || bytes.len() > self.limit || self.entries.contains_key(&sequence) {
            return;
        }
        while self.used > self.limit - bytes.len() {
            let oldest = self.order.pop_front().expect("nonempty cache");
            self.used -= self.entries.remove(&oldest).expect("entry in FIFO").len();
        }
        self.used += bytes.len();
        self.entries.insert(sequence, bytes);
        self.order.push_back(sequence);
    }
}

struct View {
    client: AppendClient,
    size: u64,
    index: RwLock<Index>,
    cache: Mutex<Cache>,
    failed: OnceLock<String>,
}

impl View {
    fn check(&self) -> Result<()> {
        if let Some(reason) = self.failed.get() {
            anyhow::bail!("{reason}");
        }
        Ok(())
    }

    async fn load(&self, blob: &Blob) -> Result<Bytes> {
        if let Some(bytes) = self
            .cache
            .lock()
            .unwrap()
            .entries
            .get(&blob.sequence)
            .cloned()
        {
            return Ok(bytes);
        }
        let bytes = self
            .client
            .read_range(&blob.key, blob.start..blob.start + blob.length as u64)
            .await?;
        self.cache
            .lock()
            .unwrap()
            .insert(blob.sequence, bytes.clone());
        Ok(bytes)
    }
}

enum Mutation {
    Write(Bytes),
    Zero(u32),
    Flush,
}

impl Mutation {
    fn payload_len(&self) -> usize {
        if let Self::Write(bytes) = self {
            bytes.len()
        } else {
            0
        }
    }
}

struct Request {
    offset: u64,
    mutation: Mutation,
    reply: oneshot::Sender<std::result::Result<(), String>>,
}

pub struct Volume {
    view: Arc<View>,
    sender: mpsc::Sender<Request>,
}

impl Volume {
    /// With a size, exclusively create a new empty volume. Without one, replay
    /// an existing volume. Each successful open takes ownership of the next
    /// journal position and fences the previous exporter's next publication.
    pub async fn open(
        client: AppendClient,
        name: &str,
        create_size: Option<u64>,
        cache_bytes: usize,
        batch_wait: Duration,
    ) -> Result<Self> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|e| anyhow!("writer randomness: {e}"))?;
        let writer = hex::encode(nonce);
        let (journal, index, size) =
            Journal::open(client.clone(), name, create_size, &writer).await?;
        let view = Arc::new(View {
            client,
            size,
            index: RwLock::new(index),
            cache: Mutex::new(Cache {
                limit: cache_bytes,
                used: 0,
                entries: HashMap::new(),
                order: VecDeque::new(),
            }),
            failed: OnceLock::new(),
        });
        let (sender, receiver) = mpsc::channel(BATCH_OPS);
        tokio::spawn(write_loop(
            view.clone(),
            journal,
            writer,
            receiver,
            batch_wait,
        ));
        Ok(Self { view, sender })
    }

    pub fn size(&self) -> u64 {
        self.view.size
    }

    fn bounds(&self, offset: u64, length: u64) -> Result<()> {
        self.view.check()?;
        ensure!(
            offset <= self.size() && length <= self.size() - offset,
            "I/O outside volume"
        );
        Ok(())
    }

    pub async fn read_at(&self, offset: u64, output: &mut [u8]) -> Result<()> {
        self.bounds(offset, output.len() as u64)?;
        let parts = self
            .view
            .index
            .read()
            .unwrap()
            .read(offset..offset + output.len() as u64);
        let mut groups: HashMap<u64, Vec<ReadPart>> = HashMap::new();
        for part in parts {
            groups.entry(part.blob.sequence).or_default().push(part);
        }
        output.fill(0);
        let mut chunks = stream::iter(groups.into_values().map(|parts| async {
            let data = self.view.load(&parts[0].blob).await?;
            Ok::<_, anyhow::Error>((parts, data))
        }))
        .buffer_unordered(8);
        while let Some((parts, bytes)) = chunks.try_next().await? {
            for part in parts {
                output[part.target..part.target + part.source.len()]
                    .copy_from_slice(&bytes[part.source]);
            }
        }
        Ok(())
    }

    pub async fn write_at(&self, mut offset: u64, bytes: &[u8]) -> Result<()> {
        self.bounds(offset, bytes.len() as u64)?;
        for chunk in bytes.chunks(BATCH_BYTES) {
            self.submit(offset, Mutation::Write(Bytes::copy_from_slice(chunk)))
                .await?;
            offset += chunk.len() as u64;
        }
        Ok(())
    }

    pub async fn zero(&self, offset: u64, length: u32) -> Result<()> {
        self.bounds(offset, length.into())?;
        if length > 0 {
            self.submit(offset, Mutation::Zero(length)).await?;
        }
        Ok(())
    }

    pub async fn flush(&self) -> Result<()> {
        self.submit(0, Mutation::Flush).await
    }

    async fn submit(&self, offset: u64, mutation: Mutation) -> Result<()> {
        self.view.check()?;
        let (reply, receive) = oneshot::channel();
        if self
            .sender
            .send(Request {
                offset,
                mutation,
                reply,
            })
            .await
            .is_err()
        {
            self.view.check()?;
            anyhow::bail!("volume writer stopped");
        }
        receive
            .await
            .context("volume writer stopped")?
            .map_err(anyhow::Error::msg)
    }
}

async fn write_loop(
    view: Arc<View>,
    mut journal: Journal,
    writer: String,
    mut requests: mpsc::Receiver<Request>,
    wait: Duration,
) {
    let mut deferred = None;
    loop {
        let first = match deferred.take() {
            Some(req) => req,
            None => match requests.recv().await {
                Some(req) => req,
                None => return,
            },
        };
        let mut size = first.mutation.payload_len();
        let mut group = vec![first];
        let deadline = Instant::now() + wait;
        while group.len() < BATCH_OPS
            && size < BATCH_BYTES
            && !matches!(group.last().unwrap().mutation, Mutation::Flush)
        {
            let next = match requests.try_recv() {
                Ok(req) => req,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
                Err(_) if wait.is_zero() => break,
                Err(_) => match timeout_at(deadline, requests.recv()).await {
                    Ok(Some(req)) => req,
                    _ => break,
                },
            };
            if size + next.mutation.payload_len() > BATCH_BYTES {
                deferred = Some(next);
                break;
            }
            size += next.mutation.payload_len();
            group.push(next);
        }
        let result = commit(&view, &mut journal, &writer, &group, size).await;
        if let Err(e) = &result {
            let _ = view.failed.set(format!(
                "volume writer stopped after a storage error: {e:#}"
            ));
        }
        let status = result.map_err(|e| format!("{e:#}"));
        for req in group {
            let _ = req.reply.send(status.clone());
        }
        if status.is_err() {
            return;
        }
    }
}

async fn commit(
    view: &View,
    journal: &mut Journal,
    writer: &str,
    requests: &[Request],
    size: usize,
) -> Result<()> {
    let mut record = Record {
        sequence: journal.sequence,
        writer: writer.to_owned(),
        changes: Vec::with_capacity(requests.len()),
        inline: if size <= INLINE_LIMIT { size } else { 0 },
    };
    let mut payloads = Vec::new();
    for req in requests {
        let (length, data) = match &req.mutation {
            Mutation::Write(bytes) => {
                payloads.push(bytes);
                (bytes.len() as u32, true)
            }
            Mutation::Zero(length) => (*length, false),
            Mutation::Flush => continue,
        };
        record.changes.push(Change {
            offset: req.offset,
            length,
            data,
        });
    }
    if record.changes.is_empty() {
        return Ok(());
    }
    let data = match payloads.as_slice() {
        [] => Bytes::new(),
        [single] => (*single).clone(),
        many => {
            let mut bytes = BytesMut::with_capacity(size);
            for payload in many {
                bytes.extend_from_slice(payload);
            }
            bytes.freeze()
        }
    };
    let blob = journal.publish(&record, data.clone(), view.size).await?;
    view.cache.lock().unwrap().insert(record.sequence, data);
    view.index.write().unwrap().apply(&record.changes, &blob);
    Ok(())
}
