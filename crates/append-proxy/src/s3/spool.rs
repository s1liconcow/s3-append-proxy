use axum::{body::Body, http::HeaderMap};
use bytes::Bytes;
use futures::stream;
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, StreamBody};
use std::{
    collections::VecDeque,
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

const READ_CHUNK: usize = 128 * 1024;
const MAX_CACHED_OBJECTS: usize = 1024;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Validator {
    pub(super) etag: String,
    pub(super) version: Option<String>,
    pub(super) length: usize,
    pub(super) checksums: Vec<(String, String)>,
    pub(super) last_modified: Option<String>,
}

impl Validator {
    fn matches(&self, live: &Self) -> bool {
        self.etag == live.etag
            && self.version == live.version
            && self.length == live.length
            && self.checksums.iter().all(|(name, expected)| {
                live.checksums
                    .iter()
                    .find(|(other, _)| other == name)
                    .is_none_or(|(_, actual)| actual == expected)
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
    entries: Mutex<VecDeque<CacheEntry>>,
}

struct CacheEntry {
    key: String,
    validator: Validator,
    body: Arc<Spool>,
}

struct Lease {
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
    File(Arc<File>),
}

pub(super) struct Spool {
    storage: Storage,
    trailers: Option<HeaderMap>,
    lease: Lease,
}

pub(super) struct Writer {
    storage: WriteStorage,
    lease: Lease,
    received: usize,
    trailers: Option<HeaderMap>,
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
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub(super) fn lookup(&self, key: &str, validator: &Validator) -> Option<Arc<Spool>> {
        let mut entries = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let position = entries
            .iter()
            .position(|entry| entry.key == key && entry.validator.matches(validator))?;
        let entry = entries.remove(position)?;
        let body = entry.body.clone();
        entries.push_back(entry);
        Some(body)
    }

    pub(super) fn remember(&self, key: String, validator: Validator, body: Arc<Spool>) {
        if body.trailers.is_some() {
            return;
        }
        let mut entries = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        entries.retain(|entry| entry.key != key);
        if entries.len() >= MAX_CACHED_OBJECTS {
            entries.pop_front();
        }
        entries.push_back(CacheEntry {
            key,
            validator,
            body,
        });
    }

    fn reserve(&self, bytes: usize) -> Option<Lease> {
        if bytes > self.max_bytes {
            return None;
        }
        let mut entries = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let available_before = self.max_bytes - bytes;
        loop {
            if self
                .used
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    (used <= available_before).then(|| used + bytes)
                })
                .is_ok()
            {
                return Some(Lease {
                    bytes,
                    used: self.used.clone(),
                });
            }
            entries.pop_front()?;
        }
    }

    pub(super) async fn writer(&self, bytes: usize) -> Option<Writer> {
        let lease = self.reserve(bytes)?;
        let storage = match &self.directory {
            Some(directory) => {
                let directory = directory.clone();
                // Unlinked temporary files release disk space on both normal
                // eviction and process failure.
                let file = tokio::task::spawn_blocking(move || tempfile::tempfile_in(directory))
                    .await
                    .ok()?
                    .ok()?;
                WriteStorage::File(tokio::fs::File::from_std(file))
            }
            None => {
                let mut memory = Vec::new();
                memory.try_reserve_exact(bytes).ok()?;
                WriteStorage::Memory(memory)
            }
        };
        Some(Writer {
            storage,
            lease,
            received: 0,
            trailers: None,
        })
    }
}

impl Writer {
    pub(super) async fn capture(mut self, mut body: Body) -> io::Result<Arc<Spool>> {
        while let Some(frame) = body.frame().await {
            self.record(&frame.map_err(io::Error::other)?).await?;
        }
        self.finish().await
    }

    pub(super) async fn record(&mut self, frame: &Frame<Bytes>) -> io::Result<()> {
        if let Some(chunk) = frame.data_ref() {
            if self.trailers.is_some() || chunk.len() > self.lease.bytes - self.received {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incorrect body framing",
                ));
            }
            self.received += chunk.len();
            match &mut self.storage {
                WriteStorage::Memory(bytes) => bytes.extend_from_slice(chunk),
                WriteStorage::File(file) => file.write_all(chunk).await?,
            }
        } else if let Some(trailers) = frame.trailers_ref() {
            if self.trailers.replace(trailers.clone()).is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate body trailers",
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn finish(self) -> io::Result<Arc<Spool>> {
        if self.lease.bytes != self.received {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incorrect body length",
            ));
        }
        let storage = match self.storage {
            WriteStorage::Memory(bytes) => Storage::Memory(bytes.into()),
            WriteStorage::File(mut file) => {
                file.flush().await?;
                Storage::File(Arc::new(file.into_std().await))
            }
        };
        Ok(Arc::new(Spool {
            storage,
            trailers: self.trailers,
            lease: self.lease,
        }))
    }
}

pub(super) fn populate_while_reading(
    storage: Arc<LocalStorage>,
    key: String,
    validator: Validator,
    writer: Writer,
    body: Body,
) -> Body {
    let state = (body, Some((writer, key, validator)));
    Body::new(StreamBody::new(stream::unfold(
        state,
        move |(mut body, mut fill)| {
            let storage = storage.clone();
            async move {
                let frame = body.frame().await;
                match frame.as_ref() {
                    Some(Ok(frame)) => {
                        if let Some((writer, _, _)) = &mut fill {
                            if writer.record(frame).await.is_err() {
                                fill = None;
                            }
                        }
                    }
                    Some(Err(_)) => fill = None,
                    _ => {}
                }
                if frame.is_none() || body.is_end_stream() {
                    if let Some((writer, key, validator)) = fill.take() {
                        if let Ok(captured) = writer.finish().await {
                            storage.remember(key, validator, captured);
                        }
                    }
                }
                frame.map(|frame| (frame, (body, fill)))
            }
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
    pub(super) fn body(self: &Arc<Self>) -> Body {
        self.read_range(0..self.lease.bytes)
    }

    pub(super) fn read_range(self: &Arc<Self>, range: Range<usize>) -> Body {
        let end = range.end;
        let stream = stream::try_unfold(
            (self.clone(), range.start, false),
            move |(spool, offset, sent_trailers)| async move {
                if offset == end {
                    return Ok::<_, io::Error>(match (&spool.trailers, sent_trailers) {
                        (Some(trailers), false) => {
                            Some((Frame::trailers(trailers.clone()), (spool, offset, true)))
                        }
                        _ => None,
                    });
                }
                let length = match &spool.storage {
                    Storage::Memory(_) => end - offset,
                    Storage::File(_) => READ_CHUNK.min(end - offset),
                };
                let chunk = match &spool.storage {
                    Storage::Memory(data) => Bytes::from_owner(MemoryChunk {
                        data: data.slice(offset..offset + length),
                        _spool: spool.clone(),
                    }),
                    Storage::File(file) => {
                        let file = file.clone();
                        tokio::task::spawn_blocking(move || {
                            let mut data = vec![0; length];
                            file.read_exact_at(&mut data, offset as u64)?;
                            Ok::<_, io::Error>(Bytes::from(data))
                        })
                        .await
                        .map_err(io::Error::other)??
                    }
                };
                Ok(Some((Frame::data(chunk), (spool, offset + length, false))))
            },
        );
        Body::new(StreamBody::new(stream))
    }
}
