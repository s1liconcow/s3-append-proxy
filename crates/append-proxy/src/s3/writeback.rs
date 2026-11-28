use super::{
    aws_encoded, cache, length,
    spool::{read_file_range, Lease, LocalStorage},
    GatewayError, Request, Upstream, UPSTREAM_HEADERS,
};
use anyhow::{ensure, Context, Result};
use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri},
    response::Response,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use http_body_util::BodyExt;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Display,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tempfile::TempPath;
use tokio::{
    io::AsyncWriteExt,
    sync::{Notify, OwnedRwLockReadGuard, OwnedSemaphorePermit, RwLock, Semaphore},
    task::AbortHandle,
    time::{sleep, timeout},
};

pub(super) const DIRECTORY: &str = "s3-api-writeback";
const RECORD_PREFIX: &str = "upload-";
const TEMP_PREFIX: &str = ".incoming-";
const RECORD_HEADER: usize = 4 + 32;
const MAX_METADATA: usize = 16 * 1024;
const MAX_RECORDS: usize = 4096;
const INGEST_TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_START: Duration = Duration::from_millis(200);
const RETRY_MAX: Duration = Duration::from_secs(30);
const PAYLOAD_HASH: &str = "x-amz-content-sha256";
const CHECKSUM: &str = "x-amz-checksum-sha256";
const ALGORITHM: &str = "x-amz-sdk-checksum-algorithm";
const WRITEBACK_HEADER: &str = "x-append-writeback";

pub(super) struct Writeback {
    journal: Arc<Journal>,
    worker: AbortHandle,
}

impl Drop for Writeback {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub(super) enum Action {
    Reply(Response),
    Forward(Option<OwnedRwLockReadGuard<()>>),
}

pub(super) struct Journal {
    bucket: String,
    directory: PathBuf,
    directory_file: File,
    _lock_file: File,
    storage: Arc<LocalStorage>,
    capacity: usize,
    slots: Arc<Semaphore>,
    state: Mutex<Queue>,
    barrier: Arc<RwLock<()>>,
    ready: Notify,
}

#[derive(Default)]
struct Queue {
    last_id: u64,
    pending: BTreeMap<u64, Arc<Pending>>,
    latest: HashMap<Vec<u8>, u64>,
    faulted: bool,
}

impl Queue {
    fn insert(&mut self, pending: Arc<Pending>) {
        self.last_id = pending.id;
        self.latest.insert(pending.key.clone(), pending.id);
        self.pending.insert(pending.id, pending);
    }

    fn pop(&mut self, pending: &Pending) {
        if self.latest.get(&pending.key) == Some(&pending.id) {
            self.latest.remove(&pending.key);
        }
        self.pending.remove(&pending.id);
    }
}

#[derive(Serialize, Deserialize)]
struct Upload {
    target: String,
    headers: Vec<(String, String)>,
    length: usize,
    sha256: String,
}

struct Pending {
    id: u64,
    key: Vec<u8>,
    upload: Upload,
    headers: HeaderMap,
    modified: HeaderValue,
    content_offset: usize,
    file: File,
    _lease: Lease,
    _slot: OwnedSemaphorePermit,
}

impl Writeback {
    pub(super) fn start(journal: Arc<Journal>, upstream: Upstream) -> Self {
        let worker = tokio::spawn(drain(journal.clone(), upstream)).abort_handle();
        Self { journal, worker }
    }

    pub(super) async fn route(
        &self,
        request: &mut Request,
        accepts_trailers: bool,
    ) -> Result<Action, GatewayError> {
        let journal = &self.journal;
        let key = scoped_key(request.uri().path(), &journal.bucket);
        if key.is_none() && !request.headers().contains_key("x-amz-copy-source") {
            return Ok(Action::Forward(None));
        }
        journal.check_healthy()?;

        if let Some(key) = key.as_ref().filter(|key| valid_key(key)) {
            if let Some(upload) = Upload::from_request(request) {
                let metadata = serde_json::to_vec(&upload).map_err(journal_error)?;
                if metadata.len() <= MAX_METADATA
                    && charge(metadata.len(), upload.length)
                        .is_some_and(|size| size <= journal.capacity)
                {
                    let body = std::mem::replace(request.body_mut(), Body::empty());
                    return Ok(Action::Reply(
                        journal.stage(key.clone(), upload, metadata, body).await?,
                    ));
                }
            }
        }

        if cache::is_read(request.method()) {
            let state = journal.state();
            if state.faulted {
                return Err(GatewayError::Journal);
            }
            if state.pending.is_empty() {
                return Ok(Action::Forward(None));
            }
            if let Some(key) = key.filter(|key| valid_key(key)) {
                if plain_object(request) {
                    let Some(id) = state.latest.get(&key) else {
                        return Ok(Action::Forward(None));
                    };
                    if let Some(pending) = state
                        .pending
                        .get(id)
                        .filter(|_| local_read(request, accepts_trailers))
                    {
                        let pending = pending.clone();
                        drop(state);
                        return Ok(Action::Reply(pending.read(request)?));
                    }
                }
            }
            return Err(GatewayError::Pending);
        }

        // Hold the barrier through live mutations, including response bodies
        // that can report an embedded S3 error after the headers.
        let guard = journal
            .barrier
            .clone()
            .try_read_owned()
            .map_err(|_| GatewayError::Pending)?;
        let state = journal.state();
        if state.faulted {
            return Err(GatewayError::Journal);
        }
        if !state.pending.is_empty() {
            return Err(GatewayError::Pending);
        }
        Ok(Action::Forward(Some(guard)))
    }
}

impl Journal {
    pub(super) async fn open(
        directory: PathBuf,
        bucket: String,
        origin: &Uri,
        region: &str,
        storage: Arc<LocalStorage>,
        capacity: usize,
    ) -> Result<Arc<Self>> {
        ensure!(
            (3..=63).contains(&bucket.len())
                && bucket.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'-')),
            "the writeback bucket must be a path-style bucket name"
        );
        let identity = serde_json::to_vec(&(1, origin.to_string(), region, &bucket))?;
        tokio::task::spawn_blocking(move || {
            create_durable_dir(&directory)?;
            let directory_file = File::open(&directory)?;
            let lock_file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(directory.join("lock"))?;
            lock_file
                .try_lock()
                .context("writeback journal is already in use")?;
            let identity_path = directory.join("identity");
            match fs::read(&identity_path) {
                Ok(saved) => ensure!(
                    saved == identity,
                    "writeback journal belongs to a different S3 target"
                ),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let mut temp = tempfile::Builder::new()
                        .prefix(TEMP_PREFIX)
                        .tempfile_in(&directory)?;
                    temp.write_all(&identity)?;
                    temp.as_file().sync_all()?;
                    temp.persist_noclobber(identity_path)?;
                    directory_file.sync_all()?;
                }
                Err(error) => return Err(error.into()),
            }
            let slots = Arc::new(Semaphore::new(MAX_RECORDS));
            let mut state = Queue::default();
            let mut saved = BTreeMap::new();
            for entry in fs::read_dir(&directory)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if let Some(id) = name.strip_prefix(RECORD_PREFIX) {
                    let id = id.parse::<u64>().context("invalid writeback record name")?;
                    ensure!(
                        id != 0 && name == record_name(id) && entry.file_type()?.is_file(),
                        "invalid writeback record"
                    );
                    saved.insert(id, entry.path());
                } else if name.starts_with(TEMP_PREFIX) {
                    fs::remove_file(entry.path())?;
                }
            }
            for (id, path) in saved {
                let pending = Pending::recover(id, &path, &bucket, &storage, &slots)
                    .with_context(|| format!("recovering writeback record {id}"))?;
                state.insert(Arc::new(pending));
            }
            directory_file.sync_all()?;
            Ok(Arc::new(Self {
                bucket,
                directory,
                directory_file,
                _lock_file: lock_file,
                storage,
                capacity,
                slots,
                state: Mutex::new(state),
                barrier: Arc::new(RwLock::new(())),
                ready: Notify::new(),
            }))
        })
        .await?
    }

    fn state(&self) -> MutexGuard<'_, Queue> {
        self.state.lock().expect("writeback queue mutex")
    }

    fn check_healthy(&self) -> Result<(), GatewayError> {
        if self.state().faulted {
            return Err(GatewayError::Journal);
        }
        Ok(())
    }

    async fn stage(
        self: &Arc<Self>,
        key: Vec<u8>,
        upload: Upload,
        metadata: Vec<u8>,
        body: Body,
    ) -> Result<Response, GatewayError> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| GatewayError::Pending)?;
        let size = charge(metadata.len(), upload.length).ok_or(GatewayError::Invalid)?;
        let lease = self
            .storage
            .reserve_lease(size)
            .ok_or(GatewayError::Pending)?;
        let directory = self.directory.clone();
        let temp = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix(TEMP_PREFIX)
                .tempfile_in(directory)
        })
        .await
        .map_err(journal_error)?
        .map_err(journal_error)?;
        let (file, path) = temp.into_parts();
        let mut file = tokio::fs::File::from_std(file);
        let offset = RECORD_HEADER + metadata.len();
        timeout(INGEST_TIMEOUT, async {
            file.write_all(&(metadata.len() as u32).to_be_bytes())
                .await
                .map_err(journal_error)?;
            file.write_all(&Sha256::digest(&metadata))
                .await
                .map_err(journal_error)?;
            file.write_all(&metadata).await.map_err(journal_error)?;
            capture(body, &mut file, &upload).await
        })
        .await
        .map_err(|_| GatewayError::Timeout)??;
        file.sync_all().await.map_err(journal_error)?;
        let file = file.into_std().await;
        let guard = timeout(INGEST_TIMEOUT, self.barrier.clone().write_owned())
            .await
            .map_err(|_| GatewayError::Pending)?;
        let journal = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            journal.check_healthy()?;
            let id = journal
                .state()
                .last_id
                .checked_add(1)
                .ok_or(GatewayError::Journal)?;
            let headers = upload.headers().map_err(journal_error)?;
            let modified = last_modified(&file).map_err(journal_error)?;
            let pending = Arc::new(Pending {
                id,
                key,
                upload,
                headers,
                modified,
                content_offset: offset,
                file,
                _lease: lease,
                _slot: slot,
            });
            journal.publish(path, pending)
        })
        .await
        .map_err(journal_error)?
    }

    fn publish(&self, path: TempPath, pending: Arc<Pending>) -> Result<Response, GatewayError> {
        let dst = self.directory.join(record_name(pending.id));
        let response = pending.ack()?;
        if let Err(error) = path
            .persist_noclobber(dst)
            .map_err(|err| err.error)
            .and_then(|()| self.directory_file.sync_all())
        {
            self.state().faulted = true;
            return Err(journal_error(error));
        }
        let _invalidate = self.storage.begin_mutation();
        self.state().insert(pending);
        self.ready.notify_one();
        Ok(response)
    }

    async fn retire(self: &Arc<Self>, pending: Arc<Pending>) -> Result<()> {
        let guard = self.barrier.clone().write_owned().await;
        let journal = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let result = fs::remove_file(journal.directory.join(record_name(pending.id)))
                .and_then(|()| journal.directory_file.sync_all());
            if result.is_err() {
                journal.state().faulted = true;
            }
            result?;
            let _invalidate = journal.storage.begin_mutation();
            journal.state().pop(&pending);
            Ok(())
        })
        .await?
    }
}

impl Upload {
    fn from_request(request: &Request) -> Option<Self> {
        if request.method() != Method::PUT
            || !plain_object(request)
            || aws_encoded(request.headers())
        {
            return None;
        }
        let mut metadata = Vec::new();
        for name in request.headers().keys() {
            if stored_header(name.as_str()) {
                let mut values = request.headers().get_all(name).iter();
                let value = values.next()?.to_str().ok()?;
                if values.next().is_some() {
                    return None;
                }
                metadata.push((name.as_str().to_owned(), value.to_owned()));
            } else if !matches!(
                name.as_str(),
                PAYLOAD_HASH
                    | "host"
                    | "x-amz-date"
                    | "content-length"
                    | "user-agent"
                    | "x-amz-user-agent"
                    | "amz-sdk-invocation-id"
                    | "amz-sdk-request"
                    | "accept"
                    | "accept-encoding"
                    | "expect"
            ) {
                return None;
            }
        }
        let signed = request.headers().get(PAYLOAD_HASH)?.to_str().ok()?;
        let checksum = match request.headers().get(CHECKSUM) {
            Some(checksum) => {
                let decoded = STANDARD.decode(checksum.as_bytes()).ok()?;
                if decoded.len() != 32 {
                    return None;
                }
                Some(hex::encode(decoded))
            }
            None => None,
        };
        if let Some(algorithm) = request.headers().get(ALGORITHM) {
            if algorithm != "SHA256" || checksum.is_none() {
                return None;
            }
        }
        let sha256 = if signed == "UNSIGNED-PAYLOAD" {
            checksum?
        } else if valid_hash(signed)
            && checksum
                .as_deref()
                .is_none_or(|checksum| checksum == signed)
        {
            signed.to_owned()
        } else {
            return None;
        };
        Some(Self {
            target: request.uri().path_and_query()?.as_str().to_owned(),
            headers: metadata,
            length: length(request.headers())?,
            sha256,
        })
    }

    fn headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            ensure!(stored_header(name), "invalid stored writeback header");
            let name = HeaderName::from_bytes(name.as_bytes())?;
            ensure!(
                headers
                    .insert(name, HeaderValue::from_str(value)?)
                    .is_none(),
                "duplicate writeback header"
            );
        }
        Ok(headers)
    }
}

impl Pending {
    fn recover(
        id: u64,
        path: &Path,
        bucket: &str,
        storage: &LocalStorage,
        slots: &Arc<Semaphore>,
    ) -> Result<Self> {
        let mut file = File::open(path)?;
        let mut prefix = [0; 4];
        file.read_exact(&mut prefix)?;
        let mut checksum = [0; 32];
        file.read_exact(&mut checksum)?;
        let metadata_len = u32::from_be_bytes(prefix) as usize;
        ensure!(
            (1..=MAX_METADATA).contains(&metadata_len),
            "invalid writeback metadata size"
        );
        let mut metadata = vec![0; metadata_len];
        file.read_exact(&mut metadata)?;
        ensure!(
            Sha256::digest(&metadata)[..] == checksum,
            "writeback metadata checksum mismatch"
        );
        let upload: Upload = serde_json::from_slice(&metadata)?;
        let size = charge(metadata_len, upload.length).context("invalid writeback record size")?;
        ensure!(
            file.metadata()?.len() == size as u64,
            "incomplete writeback record"
        );
        let lease = storage
            .reserve_lease(size)
            .context("local-state-bytes is smaller than the writeback journal")?;
        let slot = slots
            .clone()
            .try_acquire_owned()
            .context("too many recovered writeback records")?;
        let uri: Uri = upload.target.parse()?;
        let key = scoped_key(uri.path(), bucket)
            .filter(|key| valid_key(key))
            .context("invalid writeback object path")?;
        ensure!(
            uri.scheme().is_none()
                && uri.authority().is_none()
                && plain_query(&Method::PUT, uri.query()),
            "invalid writeback request target"
        );
        let headers = upload.headers()?;
        let modified = last_modified(&file)?;
        ensure!(valid_hash(&upload.sha256), "invalid writeback payload hash");
        let mut digest = Sha256::new();
        let mut chunk = vec![0; 128 * 1024];
        loop {
            let len = file.read(&mut chunk)?;
            if len == 0 {
                break;
            }
            digest.update(&chunk[..len]);
        }
        ensure!(
            hex::encode(digest.finalize()) == upload.sha256,
            "writeback payload checksum mismatch"
        );
        Ok(Self {
            id,
            key,
            upload,
            headers,
            modified,
            content_offset: RECORD_HEADER + metadata_len,
            file,
            _lease: lease,
            _slot: slot,
        })
    }

    fn ack(&self) -> Result<Response, GatewayError> {
        Response::builder()
            .header(header::ETAG, self.etag())
            .header(header::CACHE_CONTROL, "no-store")
            .header(WRITEBACK_HEADER, "pending")
            .body(Body::empty())
            .map_err(journal_error)
    }

    fn etag(&self) -> String {
        format!("\"proxy-sha256-{}\"", self.upload.sha256)
    }

    fn body(self: &Arc<Self>, range: Range<usize>) -> Body {
        let offset = self.content_offset;
        read_file_range(
            self.clone(),
            offset + range.start..offset + range.end,
            |pending| &pending.file,
        )
    }

    fn read(self: &Arc<Self>, request: &Request) -> Result<Response, GatewayError> {
        let length = self.upload.length;
        let requested_range = request.headers().get(header::RANGE);
        let requested_range = requested_range
            .map(|value| value.to_str())
            .transpose()
            .map_err(|_| GatewayError::Range(length))?;
        let range = crate::parse_range(requested_range, length as u64)
            .map_err(|_| GatewayError::Range(length))?;
        let range = range.start as usize..range.end as usize;
        let mut response = Response::builder()
            .header(WRITEBACK_HEADER, "pending")
            .header(header::ETAG, self.etag())
            .header(header::LAST_MODIFIED, self.modified.clone())
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, range.len());
        if requested_range.is_some() {
            response = response.status(StatusCode::PARTIAL_CONTENT).header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{length}", range.start, range.end - 1),
            );
        }
        let headers = response
            .headers_mut()
            .expect("valid staged response headers");
        for (name, value) in &self.headers {
            if !matches!(name.as_str(), ALGORITHM | CHECKSUM | "cache-control") {
                headers.insert(name.clone(), value.clone());
            }
        }
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers
            .entry(header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("application/octet-stream"));
        let body = if request.method() == Method::HEAD {
            Body::empty()
        } else {
            self.body(range)
        };
        response.body(body).map_err(journal_error)
    }

    fn request(self: &Arc<Self>) -> Result<Request> {
        let mut request = Request::new(self.body(0..self.upload.length));
        *request.method_mut() = Method::PUT;
        *request.uri_mut() = self.upload.target.parse()?;
        let headers = request.headers_mut();
        *headers = self.headers.clone();
        headers.insert(
            header::CONTENT_LENGTH,
            HeaderValue::from(self.upload.length),
        );
        headers.insert(PAYLOAD_HASH, HeaderValue::from_str(&self.upload.sha256)?);
        Ok(request)
    }
}

fn last_modified(file: &File) -> Result<HeaderValue> {
    let time = file.metadata()?.modified()?;
    Ok(HeaderValue::from_str(&httpdate::fmt_http_date(time))?)
}

async fn capture(
    mut body: Body,
    file: &mut tokio::fs::File,
    upload: &Upload,
) -> Result<(), GatewayError> {
    let mut digest = Sha256::new();
    let mut remaining = upload.length;
    while let Some(frame) = body.frame().await {
        let bytes = frame
            .map_err(|_| GatewayError::Incomplete)?
            .into_data()
            .map_err(|_| GatewayError::Incomplete)?;
        remaining = remaining
            .checked_sub(bytes.len())
            .ok_or(GatewayError::Incomplete)?;
        digest.update(&bytes);
        file.write_all(&bytes).await.map_err(journal_error)?;
    }
    if remaining != 0 {
        return Err(GatewayError::Incomplete);
    }
    if hex::encode(digest.finalize()) != upload.sha256 {
        return Err(GatewayError::Digest);
    }
    Ok(())
}

async fn drain(journal: Arc<Journal>, upstream: Upstream) {
    let mut delay = RETRY_START;
    loop {
        let next = {
            let state = journal.state();
            if state.faulted {
                return;
            }
            state
                .pending
                .first_key_value()
                .map(|(_, pending)| pending.clone())
        };
        let Some(pending) = next else {
            journal.ready.notified().await;
            continue;
        };
        match upload_to_s3(&pending, &upstream).await {
            Ok(()) => {
                if let Err(error) = journal.retire(pending).await {
                    journal_error(error);
                    return;
                }
                delay = RETRY_START;
            }
            Err(error) => {
                tracing::warn!(record = pending.id, %error, "S3 writeback upload remains pending");
                sleep(delay).await;
                delay = (delay * 2).min(RETRY_MAX);
            }
        }
    }
}

async fn upload_to_s3(pending: &Arc<Pending>, upstream: &Upstream) -> Result<()> {
    let response = timeout(UPSTREAM_HEADERS, async {
        let credential = upstream
            .credentials()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let response = upstream
            .send(pending.request()?, credential.as_deref(), false)
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        ensure!(
            response.status() == StatusCode::OK,
            "upstream returned {}",
            response.status()
        );
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            frame?;
        }
        Ok(())
    })
    .await;
    response.context("writeback attempt timed out")?
}

pub(super) async fn require_empty(directory: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            ensure!(
                !entry?.file_name().to_string_lossy().starts_with(RECORD_PREFIX),
                "the SSD directory has pending writes; restart with --s3-writeback-bucket to drain them"
            );
        }
        Ok(())
    }).await?
}

fn create_durable_dir(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    create_durable_dir(parent)?;
    fs::create_dir(path)?;
    File::open(parent)?.sync_all()
}

fn record_name(id: u64) -> String {
    format!("{RECORD_PREFIX}{id:020}")
}

fn charge(metadata: usize, payload: usize) -> Option<usize> {
    (RECORD_HEADER + metadata).checked_add(payload)
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn scoped_key(path: &str, bucket: &str) -> Option<Vec<u8>> {
    let path = path.strip_prefix('/')?;
    let (candidate, key) = path.split_once('/').unwrap_or((path, ""));
    percent_decode_str(candidate)
        .eq(bucket.bytes())
        .then(|| percent_decode_str(key).collect())
}

fn valid_key(key: &[u8]) -> bool {
    (1..=1024).contains(&key.len()) && std::str::from_utf8(key).is_ok()
}

fn plain_query(method: &Method, query: Option<&str>) -> bool {
    query.is_none_or(|query| match *method {
        Method::PUT => query == "x-id=PutObject",
        Method::GET => query == "x-id=GetObject",
        Method::HEAD => query == "x-id=HeadObject",
        _ => false,
    })
}

fn plain_object(request: &Request) -> bool {
    plain_query(request.method(), request.uri().query())
        && matches!(*request.method(), Method::PUT | Method::GET | Method::HEAD)
}

fn local_read(request: &Request, accepts_trailers: bool) -> bool {
    cache::can_replay(request, accepts_trailers)
        && (request.method() != Method::HEAD || !request.headers().contains_key(header::RANGE))
        && !request.headers().keys().any(|name| {
            let name = name.as_str();
            name.starts_with("if-")
                || (name.starts_with("x-amz-")
                    && !matches!(name, PAYLOAD_HASH | "x-amz-date" | "x-amz-user-agent"))
                || name == "origin"
        })
}

fn stored_header(name: &str) -> bool {
    matches!(
        name,
        "cache-control"
            | "content-type"
            | "content-disposition"
            | "content-encoding"
            | "content-language"
            | "expires"
            | CHECKSUM
            | ALGORITHM
    ) || name.starts_with("x-amz-meta-")
}

fn journal_error(error: impl Display) -> GatewayError {
    tracing::error!(%error, "S3 writeback journal error");
    GatewayError::Journal
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_rejects_a_changed_object_target() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(record_name(1));
        let good = Upload {
            target: "/bucket/a".into(),
            headers: Vec::new(),
            length: 0,
            sha256: hex::encode(Sha256::digest([])),
        };
        let metadata = serde_json::to_vec(&good).unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let storage = LocalStorage::new(None, 4096);
        let write = |metadata_to_write: &[u8]| {
            let mut file = File::create(&path).unwrap();
            file.write_all(&(metadata.len() as u32).to_be_bytes())
                .unwrap();
            file.write_all(&Sha256::digest(&metadata)).unwrap();
            file.write_all(metadata_to_write).unwrap();
        };
        write(&metadata);
        let recovered = Pending::recover(1, &path, "bucket", &storage, &slots).unwrap();
        assert_eq!(recovered.key, b"a");
        drop(recovered);

        let changed = Upload {
            target: "/bucket/b".into(),
            ..good
        };
        write(&serde_json::to_vec(&changed).unwrap());
        let Err(error) = Pending::recover(1, &path, "bucket", &storage, &slots) else {
            panic!("accepted a corrupted writeback target");
        };
        assert_eq!(error.to_string(), "writeback metadata checksum mismatch");
    }
}
