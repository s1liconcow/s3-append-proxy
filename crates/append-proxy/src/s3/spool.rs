use super::cache::{Key, Read, Reply};
use axum::body::Body;
use bytes::Bytes;
use futures::stream;
use hashlink::LinkedHashMap;
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, StreamBody};
use std::{
    fs::File,
    io,
    ops::Range,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

const READ_CHUNK: usize = 128 * 1024;
const MAX_ENTRIES: usize = 1024;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Validator {
    pub(super) etag: String,
    pub(super) version: Option<String>,
    pub(super) length: usize,
    pub(super) checksums: Vec<(String, String)>,
    pub(super) last_modified: Option<String>,
    pub(super) encoding: Vec<axum::http::HeaderValue>,
}

impl Validator {
    fn matches(&self, live: &Self) -> bool {
        self.etag == live.etag
            && self.version == live.version
            && self.length == live.length
            && self.encoding == live.encoding
            && live.checksums.iter().all(|(name, actual)| {
                self.checksums
                    .iter()
                    .find(|(other, _)| other == name)
                    .is_some_and(|(_, expected)| actual == expected)
            })
            && self
                .last_modified
                .as_ref()
                .is_none_or(|date| live.last_modified.as_ref() == Some(date))
    }
}

pub(super) struct LocalStorage {
    directory: Option<PathBuf>,
    max_bytes: usize,
    used: Arc<AtomicUsize>,
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    generation: u64,
    mutations: usize,
    entries: LinkedHashMap<EntryKey, Entry>,
}

#[derive(Eq, Hash, PartialEq)]
enum EntryKey {
    Object(Key),
    Response(Key),
}

enum Entry {
    Object(Validator, Arc<Spool>),
    Response(u64, CachedReply),
}

#[derive(Clone)]
pub(super) struct CachedReply {
    pub(super) metadata: Reply,
    pub(super) body: Arc<Spool>,
    pub(super) range: Range<usize>,
}

pub(super) struct Mutation(Arc<LocalStorage>);

impl Drop for Mutation {
    fn drop(&mut self) {
        self.0.lock().mutations -= 1;
    }
}

impl Cache {
    fn insert(&mut self, key: EntryKey, entry: Entry) {
        self.entries.insert(key, entry);
        if self.entries.len() > MAX_ENTRIES {
            self.entries.pop_front();
        }
    }
}

pub(super) struct Lease {
    bytes: usize,
    used: Arc<AtomicUsize>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

enum Storage {
    Memory(Bytes),
    File(File),
}

pub(super) struct Spool {
    storage: Storage,
    lease: Lease,
}

pub(super) struct Writer {
    owner: Arc<LocalStorage>,
    storage: WriteStorage,
    lease: Lease,
    expected: Option<usize>,
    received: usize,
}

enum WriteStorage {
    Memory(Vec<u8>),
    File(tokio::fs::File),
}

impl LocalStorage {
    pub(super) fn new(directory: Option<PathBuf>, max_bytes: usize) -> Self {
        Self {
            directory,
            max_bytes,
            used: Arc::new(AtomicUsize::new(0)),
            cache: Mutex::new(Cache::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Cache> {
        self.cache.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(super) fn lookup(&self, key: Key, validator: &Validator) -> Option<Arc<Spool>> {
        let mut cache = self.lock();
        let key = EntryKey::Object(key);
        match cache.entries.get(&key) {
            Some(Entry::Object(stored, body)) if stored.matches(validator) => {
                let body = body.clone();
                cache.entries.to_back(&key);
                Some(body)
            }
            _ => None,
        }
    }

    pub(super) fn remember(&self, key: Key, validator: Validator, body: Arc<Spool>) {
        self.lock()
            .insert(EntryKey::Object(key), Entry::Object(validator, body));
    }

    pub(super) fn begin_read(&self, key: Key) -> Option<(Read, Option<CachedReply>)> {
        let mut cache = self.lock();
        if cache.mutations != 0 {
            return None;
        }
        let read = Read {
            key,
            generation: cache.generation,
            started: Instant::now(),
        };
        let key = EntryKey::Response(key);
        let reply = match cache.entries.get(&key) {
            Some(Entry::Response(generation, reply))
                if *generation == cache.generation && reply.metadata.fresh() =>
            {
                let reply = reply.clone();
                cache.entries.to_back(&key);
                Some(reply)
            }
            _ => {
                cache.entries.remove(&key);
                None
            }
        };
        Some((read, reply))
    }

    pub(super) fn remember_reply(&self, read: Read, reply: CachedReply) {
        if !reply.metadata.fresh() {
            return;
        }
        let mut cache = self.lock();
        if cache.generation == read.generation && cache.mutations == 0 {
            let key = EntryKey::Response(read.key);
            if matches!(
                cache.entries.get(&key),
                Some(Entry::Response(generation, current))
                    if *generation == read.generation && current.metadata.started > read.started
            ) {
                return;
            }
            cache.insert(key, Entry::Response(read.generation, reply));
        }
    }

    pub(super) fn begin_mutation(self: &Arc<Self>) -> Mutation {
        let mut cache = self.lock();
        cache.generation = cache.generation.wrapping_add(1);
        cache.mutations += 1;
        Mutation(self.clone())
    }

    fn reserve(&self, bytes: usize) -> Option<()> {
        if bytes > self.max_bytes {
            return None;
        }
        if bytes == 0 {
            return Some(());
        }
        let mut cache = self.lock();
        let available_before = self.max_bytes - bytes;
        loop {
            if self
                .used
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    (used <= available_before).then(|| used + bytes)
                })
                .is_ok()
            {
                return Some(());
            }
            cache.entries.pop_front()?;
        }
    }

    pub(super) fn reserve_lease(&self, bytes: usize) -> Option<Lease> {
        self.reserve(bytes)?;
        Some(Lease {
            bytes,
            used: self.used.clone(),
        })
    }

    pub(super) async fn writer(self: &Arc<Self>, expected: Option<usize>) -> Option<Writer> {
        let bytes = expected.unwrap_or_default();
        let lease = self.reserve_lease(bytes)?;
        let storage = match &self.directory {
            Some(directory) if expected != Some(0) => {
                let directory = directory.clone();
                // Unlinked temporary files release disk space on both normal
                // eviction and process failure.
                let file = tokio::task::spawn_blocking(move || tempfile::tempfile_in(directory))
                    .await
                    .ok()?
                    .ok()?;
                WriteStorage::File(tokio::fs::File::from_std(file))
            }
            _ => {
                let mut memory = Vec::new();
                memory.try_reserve_exact(bytes).ok()?;
                WriteStorage::Memory(memory)
            }
        };
        Some(Writer {
            owner: self.clone(),
            storage,
            lease,
            expected,
            received: 0,
        })
    }
}

impl Writer {
    async fn record(&mut self, frame: &Frame<Bytes>) -> io::Result<()> {
        if let Some(chunk) = frame.data_ref() {
            if self
                .expected
                .is_some_and(|size| chunk.len() > size - self.received)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incorrect body framing",
                ));
            }
            if self.expected.is_none() {
                let available = self.owner.max_bytes - self.received;
                if chunk.len() > available || self.owner.reserve(chunk.len()).is_none() {
                    return Err(io::Error::other("cache capacity exceeded"));
                }
                self.lease.bytes += chunk.len();
                if let WriteStorage::Memory(bytes) = &mut self.storage {
                    bytes
                        .try_reserve_exact(chunk.len())
                        .map_err(io::Error::other)?;
                }
            }
            self.received += chunk.len();
            match &mut self.storage {
                WriteStorage::Memory(bytes) => bytes.extend_from_slice(chunk),
                WriteStorage::File(file) => file.write_all(chunk).await?,
            }
        } else if frame.is_trailers() {
            return Err(io::Error::other(
                "bodies with trailers are streamed directly",
            ));
        }
        Ok(())
    }

    pub(super) async fn finish(self) -> io::Result<Arc<Spool>> {
        if self.expected.is_some_and(|size| size != self.received) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incorrect body length",
            ));
        }
        let storage = match self.storage {
            WriteStorage::Memory(bytes) => Storage::Memory(bytes.into()),
            WriteStorage::File(mut file) => {
                file.flush().await?;
                Storage::File(file.into_std().await)
            }
        };
        Ok(Arc::new(Spool {
            storage,
            lease: self.lease,
        }))
    }
}

pub(super) fn capture_while_streaming(
    writer: Writer,
    body: Body,
    complete: impl FnOnce(Arc<Spool>) + Send + 'static,
) -> Body {
    let state = (body, Some((writer, complete)));
    Body::new(StreamBody::new(stream::unfold(
        state,
        |(mut body, mut fill)| async move {
            let frame = body.frame().await;
            match frame.as_ref() {
                Some(Ok(frame)) => {
                    if let Some((writer, _)) = &mut fill {
                        if writer.record(frame).await.is_err() {
                            fill = None;
                        }
                    }
                }
                Some(Err(_)) => fill = None,
                _ => {}
            }
            if frame.is_none() || body.is_end_stream() {
                if let Some((writer, complete)) = fill.take() {
                    if let Ok(captured) = writer.finish().await {
                        complete(captured);
                    }
                }
            }
            frame.map(|frame| (frame, (body, fill)))
        },
    )))
}

struct MemoryChunk {
    data: Bytes,
    _spool: Arc<Spool>,
}

impl AsRef<[u8]> for MemoryChunk {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Spool {
    pub(super) fn len(&self) -> usize {
        self.lease.bytes
    }

    pub(super) fn read_range(self: &Arc<Self>, range: Range<usize>) -> Body {
        if range.is_empty() {
            return Body::empty();
        }
        if let Storage::Memory(data) = &self.storage {
            return Body::from(Bytes::from_owner(MemoryChunk {
                data: data.slice(range),
                _spool: self.clone(),
            }));
        }
        read_file_range(self.clone(), range, |spool| {
            let Storage::File(file) = &spool.storage else {
                unreachable!("SSD spool")
            };
            file
        })
    }
}

pub(super) fn read_file_range<T: Send + Sync + 'static>(
    owner: Arc<T>,
    range: Range<usize>,
    file: fn(&T) -> &File,
) -> Body {
    if range.is_empty() {
        return Body::empty();
    }
    let end = range.end;
    let stream = stream::try_unfold((owner, range.start), move |(owner, offset)| async move {
        if offset == end {
            return Ok::<_, io::Error>(None);
        }
        let length = READ_CHUNK.min(end - offset);
        let pinned = owner.clone();
        let chunk = tokio::task::spawn_blocking(move || {
            let mut data = vec![0; length];
            file(&pinned).read_exact_at(&mut data, offset as u64)?;
            Ok::<_, io::Error>(Bytes::from(data))
        })
        .await
        .map_err(io::Error::other)??;
        Ok(Some((Frame::data(chunk), (owner, offset + length))))
    });
    Body::new(StreamBody::new(stream))
}
