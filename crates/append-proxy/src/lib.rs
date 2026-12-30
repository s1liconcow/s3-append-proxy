//! Virtual append objects with direct S3 and local replicated storage modes.
//!
//! Backend requirements: strongly consistent GET, atomic create/update
//! preconditions, and an exclusively owned prefix. Direct bucket GET returns
//! the storage representation; the proxy presents concatenated virtual objects.
mod ahead;
mod gc;
mod lanes;
mod prepare;
mod snapshots;
use ahead::{Ahead, Seen};
use lanes::{overlap, Lanes};
use snapshots::{DirectoryCache, Head, Publication, Root};
pub mod s3;
pub mod server;
mod sessions;
pub mod tier;
mod turns;
pub mod wal;

use append_core::{
    digest_hex, manifest_key, validate_object_key, validate_request_id, AppendError, AppendInput,
    Entry, Manifest, Receipt, PACKED_SEGMENT_PREFIX,
};
use axum::{
    body::{to_bytes, Body},
    extract::{Path as HttpPath, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use bytes::{Bytes, BytesMut};
use futures::{
    stream::{self, BoxStream},
    StreamExt, TryStreamExt,
};
use hashlink::LinkedHashMap;
use object_store::{
    path::Path, GetOptions, GetRange, GetResult, ObjectStore, PutMode, PutOptions, UpdateVersion,
};
use serde::Serialize;
use std::{
    borrow::Borrow,
    future::Future,
    ops::Range,
    pin::pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{sleep, timeout},
};

#[derive(Clone, Debug)]
pub struct Config {
    pub prefix: String,
    pub max_append_bytes: usize,
    pub max_manifest_bytes: usize,
    pub max_entries: usize,
    pub prefetch: usize,
    pub max_attempts: usize,
    pub io_timeout: Duration,
    pub append_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            prefix: "verify-local-append".into(),
            max_append_bytes: 8 * 1024 * 1024,
            max_manifest_bytes: 4 * 1024 * 1024,
            max_entries: 4096,
            prefetch: 4,
            max_attempts: 32,
            io_timeout: Duration::from_secs(10),
            append_timeout: Duration::from_secs(30),
        }
    }
}

impl Config {
    fn validate(&self) -> Result<(), ProxyError> {
        if self.prefix.trim_matches('/').is_empty()
            || Path::parse(&self.prefix).is_err()
            || self.max_append_bytes == 0
            || self.max_append_bytes > 256 * 1024 * 1024
            || self.max_manifest_bytes < 1024
            || self.max_manifest_bytes > 32 * 1024 * 1024
            || self.max_entries == 0
            || self.max_entries > 100_000
            || self.prefetch == 0
            || self.prefetch > 64
            || self.max_attempts == 0
            || self.max_attempts > 1024
            || self.io_timeout.is_zero()
            || self.append_timeout.is_zero()
        {
            return Err(ProxyError::Invalid(
                "invalid service limits or storage prefix".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum ProxyError {
    Invalid(String),
    TooLarge,
    NotFound,
    Retired,
    Precondition,
    Conflict(String),
    Full,
    RangeNotSatisfiable(u64),
    Backend,
    Corrupt,
    Unavailable,
    RequestTimeout,
    Unauthorized,
}
impl std::fmt::Display for ProxyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::Invalid(s) | Self::Conflict(s) => s.as_str(),
            Self::TooLarge => "append exceeds the configured byte limit",
            Self::NotFound => "virtual object does not exist",
            Self::Retired => "virtual object was permanently retired",
            Self::Precondition => "the object validator changed",
            Self::Full => "manifest capacity reached; create a new object",
            Self::RangeNotSatisfiable(_) => "requested byte range is not satisfiable",
            Self::Backend => "object storage operation failed",
            Self::Corrupt => "stored data failed integrity or manifest validation",
            Self::Unavailable => "append outcome may be unknown; retry with the same Idempotency-Key and identical body and offset",
            Self::RequestTimeout => "request body exceeded the configured receive deadline",
            Self::Unauthorized => "a valid bearer token is required",
        };
        f.write_str(message)
    }
}
impl std::error::Error for ProxyError {}
impl ProxyError {
    /// The HTTP status and the name of this error.
    fn code(&self) -> (StatusCode, &'static str) {
        match self {
            Self::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            Self::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            Self::NotFound => (StatusCode::NOT_FOUND, "not_found"),
            Self::Retired => (StatusCode::GONE, "retired"),
            Self::Precondition => (StatusCode::PRECONDITION_FAILED, "precondition_failed"),
            Self::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            Self::Full => (StatusCode::INSUFFICIENT_STORAGE, "manifest_full"),
            Self::RangeNotSatisfiable(_) => (StatusCode::RANGE_NOT_SATISFIABLE, "invalid_range"),
            Self::Backend | Self::Corrupt => (StatusCode::BAD_GATEWAY, "backend_error"),
            Self::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "retry_same_request"),
            Self::RequestTimeout => (StatusCode::REQUEST_TIMEOUT, "request_timeout"),
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
        }
    }
}
impl IntoResponse for ProxyError {
    fn into_response(self) -> Response {
        let (status, code) = self.code();
        let mut response = (
            status,
            Json(serde_json::json!({"error":code,"message":self.to_string()})),
        )
            .into_response();
        if let Self::RangeNotSatisfiable(length) = self {
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{length}")).expect("numeric header"),
            );
        }
        if status == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

fn core_error(error: AppendError) -> ProxyError {
    match error {
        AppendError::IdempotencyConflict => ProxyError::Conflict(
            "Idempotency-Key is already bound to a different append intent".into(),
        ),
        AppendError::OffsetConflict { expected, actual } => ProxyError::Conflict(format!(
            "Append-Offset {expected} does not match current length {actual}"
        )),
        AppendError::Full { .. } => ProxyError::Full,
        AppendError::Invalid(reason) => ProxyError::Invalid(reason),
        AppendError::Overflow => ProxyError::TooLarge,
    }
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub manifest: Manifest,
    pub version: UpdateVersion,
    pub etag: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct AppendReply {
    pub receipt: Receipt,
    pub replayed: bool,
}

/// What the client of an append gets.
#[derive(Serialize)]
struct Answer {
    #[serde(flatten)]
    reply: AppendReply,
    /// Parties whose offset was refused since the last append that asked.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    refused: Vec<String>,
}

pub struct ReadResult {
    pub full_length: u64,
    pub range: Range<u64>,
    pub partial: bool,
    pub etag: String,
    pub stream: BoxStream<'static, Result<Bytes, ProxyError>>,
}

#[derive(Clone)]
pub struct AppendService {
    store: Arc<dyn ObjectStore>,
    config: Config,
    directories: Arc<DirectoryCache>,
    seen: Arc<Seen>,
    lanes: Arc<Lanes>,
    flat_manifests: bool,
}

struct Write<'a> {
    input: AppendInput,
    committed: Option<&'a Receipt>,
}

impl Write<'_> {
    fn new(input: AppendInput) -> Self {
        Self {
            input,
            committed: None,
        }
    }
}

impl AppendService {
    pub fn new(store: Arc<dyn ObjectStore>, config: Config) -> Result<Self, ProxyError> {
        config.validate()?;
        Ok(Self {
            store,
            config,
            directories: Arc::default(),
            seen: Arc::default(),
            lanes: Arc::default(),
            flat_manifests: false,
        })
    }
    /// Keep writing v1 during rolling upgrades. Existing v2 logs remain paged.
    pub fn with_flat_manifests(mut self, flat: bool) -> Self {
        self.flat_manifests = flat;
        self
    }
    pub fn config(&self) -> &Config {
        &self.config
    }
    fn location(&self, relative: &str) -> Path {
        Path::from(format!(
            "{}/{}",
            self.config.prefix.trim_end_matches('/'),
            relative
        ))
    }
    fn validate_key(key: &str) -> Result<(), ProxyError> {
        validate_object_key(key).map_err(core_error)
    }
    async fn load(&self, key: &str) -> Result<Option<Head>, ProxyError> {
        let result = match timeout(
            self.config.io_timeout,
            self.store.get(&self.location(&manifest_key(key))),
        )
        .await
        {
            Err(_) => return Err(ProxyError::Backend),
            Ok(Err(object_store::Error::NotFound { .. })) => return Ok(None),
            Ok(Err(_)) => return Err(ProxyError::Backend),
            Ok(Ok(result)) => result,
        };
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        if version.e_tag.is_none() && version.version.is_none() {
            return Err(ProxyError::Corrupt);
        }
        let bytes = timeout(
            self.config.io_timeout,
            read_bounded(result, self.config.max_manifest_bytes),
        )
        .await
        .map_err(|_| ProxyError::Backend)??;
        if bytes.as_ref() == gc::TOMBSTONE {
            self.seen.remove(key);
            return Err(ProxyError::Retired);
        }
        let root = Arc::new(Root::decode(&bytes, &self.config)?);
        self.seen.insert(key, &root);
        // The root commits to every immutable descendant by digest.
        let etag = format!("\"{}\"", digest_hex(&bytes));
        Ok(Some(Head {
            root,
            version,
            etag,
        }))
    }

    async fn head(&self, key: &str) -> Result<Head, ProxyError> {
        Self::validate_key(key)?;
        self.load(key).await?.ok_or(ProxyError::NotFound)
    }

    pub async fn snapshot(&self, key: &str) -> Result<Snapshot, ProxyError> {
        let Head {
            root,
            version,
            etag,
        } = self.head(key).await?;
        Ok(Snapshot {
            manifest: Arc::unwrap_or_clone(root).materialize(self, None).await?,
            version,
            etag,
        })
    }

    pub async fn append(
        &self,
        key: &str,
        request_id: &str,
        payload: Bytes,
        expected_offset: Option<u64>,
    ) -> Result<AppendReply, ProxyError> {
        Self::validate_key(key)?;
        validate_request_id(request_id).map_err(core_error)?;
        if payload.len() > self.config.max_append_bytes {
            return Err(ProxyError::TooLarge);
        }
        let input = AppendInput::from_bytes(key, request_id, &payload, expected_offset);
        input.validate().map_err(core_error)?;
        self.enqueue(key, input, payload).await
    }

    // Ordered archive batches have an object to themselves.
    // A failed conditional write always causes fresh planning against the store.
    async fn publish(
        &self,
        key: &str,
        payload: Bytes,
        writes: &[Write<'_>],
    ) -> Result<AppendReply, ProxyError> {
        let segment = match writes {
            [] => return Err(ProxyError::Corrupt),
            [write] => write.input.segment.clone(),
            _ => format!("{PACKED_SEGMENT_PREFIX}{}", digest_hex(&payload)),
        };
        timeout(self.config.append_timeout, async {
            let mut uploaded = false;
            for attempt in 0..self.config.max_attempts {
                let result = self
                    .publish_once(key, &payload, &segment, writes, &mut uploaded)
                    .await;
                match result {
                    Err(ProxyError::Backend) => backoff(attempt).await,
                    other => return other,
                }
            }
            // A last CAS may have committed despite a lost response. Only
            // resolve existing receipts here, never issue another write.
            if let Ok(Some(head)) = self.load(key).await {
                let mut root = Arc::unwrap_or_clone(head.root);
                if let Ok(reply) = root.plan(self, writes, &segment).await {
                    if reply.replayed {
                        return Ok(reply);
                    }
                }
            }
            Err(ProxyError::Unavailable)
        })
        .await
        .map_err(|_| ProxyError::Unavailable)?
    }

    async fn publish_once(
        &self,
        key: &str,
        payload: &Bytes,
        segment: &str,
        writes: &[Write<'_>],
        uploaded: &mut bool,
    ) -> Result<AppendReply, ProxyError> {
        let mut upload = pin!(async {
            if !*uploaded {
                self.put_immutable(segment, payload.clone()).await?;
                *uploaded = true;
            }
            Ok::<_, ProxyError>(())
        });
        // Only a large batch gains much from an early start. Nobody waits for small ones,
        // and storing them faster only makes more of them, in the way of new appends.
        let (head, stored) = match payload.len() < EARLY {
            true => (self.load(key).await, None),
            false => overlap(self.load(key), &mut upload).await,
        };
        let head = head?;
        let root = head.as_ref().map(|head| (*head.root).clone());
        let mut root = root.unwrap_or_default();
        let reply = root.plan(self, writes, segment).await?;
        if reply.replayed {
            return Ok(reply);
        }
        let prepared = root.prepare(self)?;
        let data = async {
            match stored {
                Some(result) => result,
                None => upload.await,
            }
        };
        tokio::try_join!(biased; data, self.put_metadata(&prepared.objects))?;
        self.put_root(key, head.as_ref(), prepared).await?;
        Ok(reply)
    }

    async fn put_metadata(&self, objects: &[(String, Bytes)]) -> Result<(), ProxyError> {
        let uploads: Vec<_> = objects
            .iter()
            .map(|(path, bytes)| self.put_immutable(path, bytes.clone()))
            .collect();
        stream::iter(uploads)
            .buffer_unordered(self.config.prefetch)
            .try_collect()
            .await
    }

    /// Commit a root in place of the one that it was planned from.
    async fn put_root(
        &self,
        key: &str,
        old: Option<&Head>,
        new: Publication,
    ) -> Result<Head, ProxyError> {
        let mode = old.map_or(PutMode::Create, |head| {
            PutMode::Update(head.version.clone())
        });
        let etag = format!("\"{}\"", digest_hex(&new.bytes));
        let result = timeout(
            self.config.io_timeout,
            self.store.put_opts(
                &self.location(&manifest_key(key)),
                new.bytes.into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            ),
        )
        .await
        .map_err(|_| ProxyError::Backend)?
        .map_err(|_| ProxyError::Backend)?;
        let root = Arc::new(new.root);
        self.seen.insert(key, &root);
        Ok(Head {
            root,
            version: result.into(),
            etag,
        })
    }

    async fn put_immutable(&self, path: &str, bytes: Bytes) -> Result<(), ProxyError> {
        let path = self.location(path);
        let options = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match timeout(
            self.config.io_timeout,
            self.store.put_opts(&path, bytes.clone().into(), options),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            )) => {
                // Another writer may have sealed exactly the same prefix.
                // Never publish an existing immutable object on name alone.
                let existing = timeout(self.config.io_timeout, async {
                    let object = self
                        .store
                        .get(&path)
                        .await
                        .map_err(|_| ProxyError::Backend)?;
                    read_bounded(object, bytes.len()).await
                })
                .await
                .map_err(|_| ProxyError::Backend)??;
                if existing != bytes {
                    return Err(ProxyError::Corrupt);
                }
                Ok(())
            }
            _ => Err(ProxyError::Backend),
        }
    }

    pub async fn read(
        &self,
        key: &str,
        range_header: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        let (head, ahead) = self.head_and_ahead(key, range_header).await?;
        self.read_head(head, ahead, range_header).await
    }

    async fn read_head(
        &self,
        head: Head,
        ahead: Ahead,
        range: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        let length = head.root.length;
        let selection = parse_range(range, length)?;
        let root = Arc::unwrap_or_clone(head.root);
        let entries = root.entries(self, selection, None).await?;
        let segments = ahead.finish().await;
        let service = self.clone();
        read_entries(
            length,
            entries,
            head.etag,
            range,
            &self.config,
            |largest| window(&self.config, largest),
            move |_, entry| {
                // The entry comes from the root just read, and its digest is checked.
                let bytes = segments.get(&entry.segment).cloned();
                let service = service.clone();
                async move {
                    match bytes {
                        Some(bytes) => Ok(bytes),
                        None => service.segment_bytes(&entry).await,
                    }
                }
            },
        )
    }

    pub fn read_snapshot(
        &self,
        snapshot: Snapshot,
        range_header: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        self.read_entries(
            snapshot.manifest.length,
            snapshot.manifest.entries,
            snapshot.etag,
            range_header,
        )
    }

    fn read_entries(
        &self,
        length: u64,
        entries: Vec<Entry>,
        etag: String,
        range_header: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        let service = self.clone();
        read_entries(
            length,
            entries,
            etag,
            range_header,
            &self.config,
            |largest| window(&self.config, largest),
            move |_, entry| {
                let service = service.clone();
                async move { service.segment_bytes(&entry).await }
            },
        )
    }

    async fn segment_bytes(&self, entry: &Entry) -> Result<Bytes, ProxyError> {
        if let Some((path, range)) = entry.packed_segment() {
            let result = self
                .store
                .get_opts(
                    &self.location(path),
                    GetOptions {
                        range: Some(GetRange::Bounded(range.clone())),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|_| ProxyError::Backend)?;
            if result.range != range {
                return Err(ProxyError::Corrupt);
            }
            return read_bounded_length(result, self.config.max_append_bytes, entry.length).await;
        }
        let result = self
            .store
            .get(&self.location(&entry.segment))
            .await
            .map_err(|_| ProxyError::Backend)?;
        read_bounded(result, self.config.max_append_bytes).await
    }
}

/// Archive batches from this size on are uploaded while their root is read.
const EARLY: usize = 1 << 20;

/// How many segments of up to this size to fetch at once. Small ones cost little memory,
/// and otherwise each would cost a part of a round trip.
fn window(config: &Config, largest: u64) -> usize {
    let small = config.prefetch as u64 * (1 << 20) / largest.max(1);
    config.prefetch.max(small.min(64) as usize)
}

fn manifest_etag(manifest: &Manifest) -> Result<String, ProxyError> {
    let encoded = serde_json::to_vec(manifest).map_err(|_| ProxyError::Corrupt)?;
    Ok(format!("\"{}\"", digest_hex(&encoded)))
}

fn read_entries<F, Fetch>(
    full_length: u64,
    entries: impl IntoIterator<Item = impl Borrow<Entry>>,
    etag: String,
    range_header: Option<&str>,
    config: &Config,
    window: impl FnOnce(u64) -> usize,
    fetch: F,
) -> Result<ReadResult, ProxyError>
where
    F: Fn(u64, Entry) -> Fetch + Send + 'static,
    Fetch: Future<Output = Result<Bytes, ProxyError>> + Send + 'static,
{
    let range = parse_range(range_header, full_length)?;
    let partial = range_header.is_some();
    let selected: Vec<_> = entries
        .into_iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let entry = entry.borrow();
            let start = range.start.max(entry.offset);
            let end = range.end.min(entry.offset + entry.length);
            (start < end).then(|| {
                let slice = (start - entry.offset) as usize..(end - entry.offset) as usize;
                (index as u64 + 1, entry.clone(), slice)
            })
        })
        .collect();
    let duration = config.io_timeout;
    let largest = selected.iter().map(|(_, entry, _)| entry.length).max();
    let window = window(largest.unwrap_or(0));
    let stream = stream::iter(selected)
        .map(move |(generation, entry, slice)| {
            let length = entry.length;
            let hash = entry.sha256.clone();
            let bytes = fetch(generation, entry);
            async move {
                let bytes = timeout(duration, bytes)
                    .await
                    .map_err(|_| ProxyError::Backend)??;
                if bytes.len() as u64 != length || digest_hex(&bytes) != hash {
                    return Err(ProxyError::Corrupt);
                }
                Ok(bytes.slice(slice))
            }
        })
        .buffered(window)
        .boxed();
    Ok(ReadResult {
        full_length,
        range,
        partial,
        etag,
        stream,
    })
}

async fn read_bounded(result: GetResult, max: usize) -> Result<Bytes, ProxyError> {
    let length = result.meta.size;
    read_bounded_length(result, max, length).await
}

async fn read_bounded_length(
    result: GetResult,
    max: usize,
    length: u64,
) -> Result<Bytes, ProxyError> {
    if length > max as u64 {
        return Err(ProxyError::Corrupt);
    }
    let expected = length as usize;
    let mut body = result.into_stream();
    let first = body
        .next()
        .await
        .transpose()
        .map_err(|_| ProxyError::Backend)?
        .unwrap_or_default();
    if first.len() > expected {
        return Err(ProxyError::Corrupt);
    }
    let Some(second) = body.next().await else {
        if first.len() != expected {
            return Err(ProxyError::Corrupt);
        }
        // In-memory and single-frame responses retain their existing buffer.
        return Ok(first);
    };
    let second = second.map_err(|_| ProxyError::Backend)?;
    if second.len() > expected - first.len() {
        return Err(ProxyError::Corrupt);
    }
    let mut buffer = BytesMut::with_capacity(expected);
    buffer.extend_from_slice(&first);
    buffer.extend_from_slice(&second);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| ProxyError::Backend)?;
        if chunk.len() > expected - buffer.len() {
            return Err(ProxyError::Corrupt);
        }
        buffer.extend_from_slice(&chunk);
    }
    if buffer.len() != expected {
        return Err(ProxyError::Corrupt);
    }
    Ok(buffer.freeze())
}

async fn backoff(attempt: usize) {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let tick = COUNTER.fetch_add(1, Ordering::Relaxed);
    let jitter = tick.wrapping_mul(6364136223846793005).rotate_left(17) % 7;
    sleep(Duration::from_millis((1u64 << attempt.min(6)) + jitter)).await;
}

pub fn parse_range(header: Option<&str>, length: u64) -> Result<Range<u64>, ProxyError> {
    let Some(header) = header else {
        return Ok(0..length);
    };
    let value = header
        .strip_prefix("bytes=")
        .ok_or_else(|| ProxyError::Invalid("only bytes ranges are supported".into()))?;
    if value.contains(',') {
        return Err(ProxyError::Invalid(
            "only one byte range is supported".into(),
        ));
    }
    let (start, end) = value
        .split_once('-')
        .ok_or_else(|| ProxyError::Invalid("invalid byte range".into()))?;
    if length == 0 {
        return Err(ProxyError::RangeNotSatisfiable(length));
    }
    if start.is_empty() {
        let suffix: u64 = end
            .parse()
            .map_err(|_| ProxyError::Invalid("invalid suffix range".into()))?;
        if suffix == 0 {
            return Err(ProxyError::RangeNotSatisfiable(length));
        }
        return Ok(length.saturating_sub(suffix)..length);
    }
    let start: u64 = start
        .parse()
        .map_err(|_| ProxyError::Invalid("invalid range start".into()))?;
    if start >= length {
        return Err(ProxyError::RangeNotSatisfiable(length));
    }
    let end = if end.is_empty() {
        length
    } else {
        let inclusive: u64 = end
            .parse()
            .map_err(|_| ProxyError::Invalid("invalid range end".into()))?;
        if inclusive < start {
            return Err(ProxyError::RangeNotSatisfiable(length));
        }
        inclusive.saturating_add(1).min(length)
    };
    Ok(start..end)
}

#[derive(Clone)]
enum Backend {
    Direct(Arc<AppendService>),
    Wal(Arc<wal::Wal>),
    Tiered(Arc<tier::Tier>),
}

impl Backend {
    fn config(&self) -> &Config {
        match self {
            Self::Direct(service) => service.config(),
            Self::Wal(service) => service.config(),
            Self::Tiered(service) => service.config(),
        }
    }

    async fn append(
        &self,
        key: &str,
        id: &str,
        payload: Bytes,
        offset: Option<u64>,
    ) -> Result<AppendReply, ProxyError> {
        match self {
            Self::Direct(service) => service.append(key, id, payload, offset).await,
            Self::Wal(service) => service.append(key, id, payload, offset).await,
            Self::Tiered(service) => service.append(key, id, payload, offset).await,
        }
    }

    async fn pin(
        &self,
        key: &str,
        range: Option<&str>,
        head: bool,
    ) -> Result<Pinned<'_>, ProxyError> {
        match self {
            Self::Wal(service) => Ok(Pinned::Wal(service.view(key, range, head).await?)),
            Self::Direct(service) => {
                // HEAD needs no data.
                let range = range.filter(|_| !head);
                let (head, ahead) = service.head_and_ahead(key, range).await?;
                Ok(Pinned::Direct(service, head, ahead))
            }
            Self::Tiered(service) => Ok(Pinned::Tiered(service, service.record(key).await?)),
        }
    }
}

// Inspect validators and HEAD without fetching archived pages. GET uses the
// same pinned root even if another writer commits during page selection.
enum Pinned<'a> {
    Wal(wal::View),
    Direct(&'a AppendService, Head, Ahead),
    Tiered(&'a tier::Tier, Arc<tier::Record>),
}

impl Pinned<'_> {
    fn length(&self) -> u64 {
        match self {
            Self::Wal(view) => view.length,
            Self::Direct(_, head, _) => head.root.length,
            Self::Tiered(_, record) => record.manifest.length,
        }
    }

    /// A tier hashes the whole manifest for it, once per version.
    fn etag(&self) -> &str {
        match self {
            Self::Wal(view) => &view.etag,
            Self::Direct(_, head, _) => &head.etag,
            Self::Tiered(_, record) => record.etag(),
        }
    }

    async fn read(
        self,
        key: &str,
        range: Option<&str>,
        etag: String,
    ) -> Result<ReadResult, ProxyError> {
        match self {
            Self::Wal(view) => Ok(view.read()),
            Self::Direct(service, head, ahead) => service.read_head(head, ahead, range).await,
            Self::Tiered(service, record) => {
                service.read_committed(key, &record.manifest, etag, range)
            }
        }
    }
}

#[derive(Clone)]
struct AppState {
    backend: Backend,
    bearer: Option<Arc<str>>,
    permits: Arc<Semaphore>,
    sessions: Arc<Semaphore>,
    internal: bool,
    refusals: Arc<Refusals>,
}

/// Which parties had their offset refused, by object. The writer that wins cannot see
/// this in the object, and may go on winning without knowing that there are others.
#[derive(Default)]
struct Refusals(Mutex<LinkedHashMap<String, Vec<String>>>);

impl Refusals {
    fn note(&self, key: &str, party: &str) {
        let mut objects = self.0.lock().unwrap();
        let mut parties = objects.remove(key).unwrap_or_default();
        if parties.len() < 8 && !parties.iter().any(|other| other == party) {
            parties.push(party.to_owned());
        }
        objects.insert(key.to_owned(), parties);
        if objects.len() > 1024 {
            objects.pop_front();
        }
    }

    fn take(&self, key: &str) -> Vec<String> {
        self.0.lock().unwrap().remove(key).unwrap_or_default()
    }
}

pub fn router(service: Arc<AppendService>, bearer: Option<String>, max_inflight: usize) -> Router {
    router_with_retirement(service, bearer, max_inflight, false)
}

pub fn router_with_retirement(
    service: Arc<AppendService>,
    bearer: Option<String>,
    max_inflight: usize,
    allow_retire: bool,
) -> Router {
    object_routes(
        Backend::Direct(service),
        bearer,
        max_inflight,
        false,
        allow_retire,
    )
}

fn tier_routes(
    service: Arc<tier::Tier>,
    bearer: Option<String>,
    max_inflight: usize,
    internal: bool,
    allow_retire: bool,
) -> Router {
    object_routes(
        Backend::Tiered(service),
        bearer,
        max_inflight,
        internal,
        allow_retire,
    )
}

fn object_routes(
    backend: Backend,
    bearer: Option<String>,
    max_inflight: usize,
    internal: bool,
    allow_retire: bool,
) -> Router {
    let mut methods = get(object_request)
        .head(object_request)
        .post(object_request);
    if allow_retire {
        methods = methods.delete(object_request);
    }
    let state = AppState {
        backend,
        bearer: bearer.map(Into::into),
        permits: Arc::new(Semaphore::new(max_inflight.max(1))),
        sessions: Arc::new(Semaphore::new(max_inflight.max(1))),
        internal,
        refusals: Arc::default(),
    };
    let mut router = Router::new();
    if !internal {
        router = router.route(
            "/healthz",
            get(|| async { Json(serde_json::json!({"status":"ok"})) }),
        );
    }
    let route = if internal {
        "/_raft/object/{key}"
    } else {
        "/v1/objects/{*key}"
    };
    if !internal && matches!(state.backend, Backend::Wal(_)) {
        router = sessions::routes(router);
    }
    router.route(route, methods).with_state(state)
}

fn authenticate(headers: &HeaderMap, token: &Option<Arc<str>>) -> Result<(), ProxyError> {
    let Some(expected) = token else {
        return Ok(());
    };
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    let mut difference = supplied.len() ^ expected.len();
    for (index, byte) in expected.bytes().enumerate() {
        difference |= usize::from(byte ^ supplied.as_bytes().get(index).copied().unwrap_or(0));
    }
    if difference == 0 {
        Ok(())
    } else {
        Err(ProxyError::Unauthorized)
    }
}

async fn object_request(
    State(state): State<AppState>,
    HttpPath(mut key): HttpPath<String>,
    request: Request,
) -> Result<Response, ProxyError> {
    if state.internal {
        let Backend::Tiered(tier) = &state.backend else {
            return Err(ProxyError::Unauthorized);
        };
        tier.check_peer(request.headers())?;
        key = hex::decode(key)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or_else(|| ProxyError::Invalid("invalid forwarded object key".into()))?;
    } else {
        authenticate(request.headers(), &state.bearer)?;
    }
    AppendService::validate_key(&key)?;
    // Acquire before reading POST bodies. GET retains its permit until the body
    // is consumed or dropped, bounding aggregate prefetch buffers.
    let permit = state
        .permits
        .clone()
        .try_acquire_owned()
        .map_err(|_| ProxyError::Unavailable)?;
    if let Backend::Tiered(tier) = &state.backend {
        if !state.internal {
            if let Some(target) = tier.target(&key)? {
                return tier.forward(target, &key, request, permit).await;
            }
        }
    }
    let (parts, body) = request.into_parts();
    if parts.method == Method::DELETE {
        let etag = match (
            parts.headers.get(header::IF_MATCH),
            parts.headers.get(header::IF_NONE_MATCH),
        ) {
            (Some(h), None) => Some(
                h.to_str()
                    .ok()
                    .filter(|v| {
                        v.strip_prefix('"')
                            .and_then(|v| v.strip_suffix('"'))
                            .is_some_and(|hash| {
                                hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())
                            })
                    })
                    .ok_or_else(|| {
                        ProxyError::Invalid("expected a single strong object validator".into())
                    })?,
            ),
            (None, Some(h)) if h == "*" => None,
            _ => {
                return Err(ProxyError::Invalid(
                    "retirement requires If-Match or If-None-Match: *".into(),
                ))
            }
        };
        match &state.backend {
            Backend::Wal(_) => return Err(ProxyError::Invalid("retirement unavailable".into())),
            Backend::Direct(service) => service.retire(&key, etag).await?,
            Backend::Tiered(service) => service.retire(&key, etag).await?,
        }
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    if parts.method == Method::POST {
        let id = parts
            .headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| ProxyError::Invalid("Idempotency-Key is required".into()))?;
        validate_request_id(id).map_err(core_error)?;
        let offset = parts
            .headers
            .get("append-offset")
            .map(|v| {
                v.to_str()
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| {
                        ProxyError::Invalid("Append-Offset must be an unsigned integer".into())
                    })
            })
            .transpose()?;
        let party = parts.headers.get("append-party");
        let party = party
            .map(|v| {
                v.to_str()
                    .ok()
                    .filter(|party| (1..=128).contains(&party.len()))
                    .ok_or_else(|| ProxyError::Invalid("invalid Append-Party header".into()))
            })
            .transpose()?;
        let payload = timeout(
            state.backend.config().io_timeout,
            to_bytes(body, state.backend.config().max_append_bytes),
        )
        .await
        .map_err(|_| ProxyError::RequestTimeout)?
        .map_err(|_| ProxyError::TooLarge)?;
        let result = state.backend.append(&key, id, payload, offset).await;
        let mut refused = Vec::new();
        if let Some(party) = party {
            match &result {
                Ok(_) => refused = state.refusals.take(&key),
                Err(ProxyError::Conflict(_)) => state.refusals.note(&key, party),
                Err(_) => {}
            }
        }
        let reply = result?;
        let status = if reply.replayed {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        };
        return Ok((status, Json(Answer { reply, refused })).into_response());
    }
    let head = parts.method == Method::HEAD;
    let range = if head {
        None
    } else {
        parts
            .headers
            .get(header::RANGE)
            .map(|v| {
                v.to_str()
                    .map_err(|_| ProxyError::Invalid("invalid Range header".into()))
            })
            .transpose()?
    };
    let pinned = state.backend.pin(&key, range, head).await?;
    let floor = match &pinned {
        Pinned::Wal(view) => Some(view.start),
        _ => None,
    };
    let length = pinned.length();
    let condition = parts
        .headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());
    // A client that follows a growing object asks for each version once, and
    // needs no validator.
    let minimal = condition.is_none()
        && parts
            .headers
            .get("prefer")
            .is_some_and(|v| v == "return=minimal");
    let etag = if minimal { "" } else { pinned.etag() };
    if condition.is_some_and(|v| {
        v.split(',')
            .map(str::trim)
            .any(|tag| tag == "*" || tag == etag)
    }) {
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        response.headers_mut().insert(
            header::ETAG,
            HeaderValue::from_str(etag).expect("digest etag"),
        );
        return Ok(response);
    }
    // HEAD ignores Range as required for a full representation's metadata.
    let read = if parts.method == Method::HEAD {
        ReadResult {
            full_length: length,
            range: 0..length,
            partial: false,
            etag: etag.to_owned(),
            stream: stream::empty().boxed(),
        }
    } else {
        let etag = etag.to_owned();
        pinned.read(&key, range, etag).await?
    };
    let status = if read.partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let body = if parts.method == Method::HEAD {
        Body::empty()
    } else {
        let stream = stream::unfold((read.stream, permit), |(mut stream, permit)| async move {
            stream.next().await.map(|value| (value, (stream, permit)))
        });
        Body::from_stream(stream)
    };
    let mut response = (status, body).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Some(start) = floor {
        headers.insert("append-start", start.into());
    }
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&(read.range.end - read.range.start).to_string())
            .expect("numeric header"),
    );
    if !minimal {
        headers.insert(
            header::ETAG,
            HeaderValue::from_str(&read.etag).expect("digest etag"),
        );
    }
    if read.partial {
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&format!(
                "bytes {}-{}/{}",
                read.range.start,
                read.range.end - 1,
                read.full_length
            ))
            .expect("numeric header"),
        );
    }
    Ok(response)
}
