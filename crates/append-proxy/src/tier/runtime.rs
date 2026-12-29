use super::{
    manifests::Record,
    replica::{Position, Replica},
    store::Store,
    Command, DrainRecord, Limits,
};
use crate::{
    authenticate, manifest_etag, read_entries, AppendReply, AppendService, Config, ProxyError,
    ReadResult,
};
use anyhow::{anyhow, ensure, Context, Result};
use append_core::{digest_hex, validate_object_key, validate_request_id, Manifest};
use axum::{
    body::{to_bytes, Body},
    extract::{Path as HttpPath, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use bytes::Bytes;
use futures::StreamExt;
use protobuf::Message as _;
use raft::prelude::{Message, MessageType};
use std::{
    cell::Cell,
    collections::BTreeMap,
    fs::{self, OpenOptions},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore},
    time::{interval, sleep, timeout, MissedTickBehavior},
};

const TICK: Duration = Duration::from_millis(100);
const IDLE_DRAIN: Duration = Duration::from_millis(150);
const RPC_DEADLINE: Duration = Duration::from_secs(5);
const PEER_ROUTE: &str = "/_raft/message/{group}";
/// Larger appends would keep a thread that serves connections for too long.
const MAX_DIRECT_BYTES: usize = 64 * 1024;
/// Larger appends of a thread that can wait are often chunks sent side by side.
/// On the threads of their shards, their disk writes overlap.
const MAX_PATIENT_BYTES: usize = 512 * 1024;
/// Payload that may join one Raft round, unless a single append is larger.
const MAX_ROUND_BYTES: usize = 1024 * 1024;
const IDENTITY_HEADER: &str = "x-append-cluster";

pub struct TierConfig {
    pub directory: Option<PathBuf>,
    pub node_id: u64,
    pub peers: BTreeMap<u64, String>,
    pub peer_token: Option<String>,
    pub shards: usize,
    pub state_bytes: usize,
    /// Group pending records up to this many payload bytes. Zero disables packing.
    pub drain_batch_bytes: usize,
    pub drain_batch_records: usize,
    /// Stable identity of the archive backing store, including bucket and prefix.
    pub archive_id: Option<String>,
}

type Answer<T> = oneshot::Sender<Result<T, ProxyError>>;

enum Event {
    Tick,
    Peer(Message),
    Transport {
        to: u64,
        snapshot: bool,
        delivered: bool,
    },
    Write(Command, Answer<Option<AppendReply>>),
    Read(String, Answer<Arc<Record>>),
    Contains(String, Answer<bool>),
    Payload(String, u64, Answer<Option<Bytes>>),
    Drain(String, usize, usize, Answer<Option<Vec<DrainRecord>>>),
}

struct Outbound {
    group: usize,
    message: Message,
}

impl Event {
    /// Bytes to replicate.
    fn weight(&self) -> usize {
        match self {
            Event::Write(Command::Append { payload, .. }, _) => payload.len(),
            _ => 0,
        }
    }

    /// Whether to handle this on the thread that asks. Without a disk that
    /// costs less than waking another thread and being woken by it.
    fn brief(&self) -> bool {
        self.weight() <= MAX_DIRECT_BYTES && !matches!(self, Event::Drain(..))
    }
}

thread_local! {
    static PATIENT: Cell<bool> = const { Cell::new(false) };
}

/// Let requests of this thread wait for the disk on it, and not only for a
/// thread that does. This leaves out large appends. Nothing else may depend on
/// this thread in the meantime.
pub fn wait_here() {
    PATIENT.set(true);
}

struct Group {
    events: mpsc::Sender<Event>,
    /// Events sent to the group's thread and not yet handled.
    queued: Arc<AtomicUsize>,
    shard: Arc<Mutex<Option<Shard>>>,
    /// Nothing the shard does waits for a disk.
    in_memory: bool,
    leader: Arc<AtomicU64>,
}

impl Group {
    /// Handle an event here if the shard is free, or else on its thread.
    fn submit(&self, event: Event) -> Result<(), ProxyError> {
        let patient = PATIENT.get() && (self.in_memory || event.weight() <= MAX_PATIENT_BYTES);
        // Events that already wait go first.
        if (patient || self.in_memory && event.brief()) && self.queued.load(Ordering::SeqCst) == 0 {
            if let Ok(mut shard) = self.shard.try_lock() {
                advance(&mut shard, [event]);
                return Ok(());
            }
        }
        self.queued.fetch_add(1, Ordering::SeqCst);
        self.events.try_send(event).map_err(|_| {
            self.queued.fetch_sub(1, Ordering::SeqCst);
            ProxyError::Unavailable
        })
    }

    /// Queue an event for the group's thread, waiting for room.
    async fn report(&self, event: Event) {
        self.queued.fetch_add(1, Ordering::SeqCst);
        if self.events.send(event).await.is_err() {
            self.queued.fetch_sub(1, Ordering::SeqCst);
        }
    }

    async fn ask<T>(
        &self,
        duration: Duration,
        event: impl FnOnce(Answer<T>) -> Event,
    ) -> Result<T, ProxyError> {
        let (reply, response) = oneshot::channel();
        self.submit(event(reply))?;
        timeout(duration, response)
            .await
            .map_err(|_| ProxyError::Unavailable)?
            .map_err(|_| ProxyError::Unavailable)?
    }
}

pub struct Tier {
    config: Config,
    archive: Option<Arc<AppendService>>,
    wal: Option<Arc<crate::wal::Wal>>,
    drain_batch_bytes: usize,
    drain_batch_records: usize,
    recover_from_archive: bool,
    groups: Vec<Arc<Group>>,
    node_id: u64,
    peers: BTreeMap<u64, String>,
    peer_token: Option<Arc<str>>,
    identity: String,
    max_rpc_bytes: usize,
    rpc_permits: Semaphore,
    client: reqwest::Client,
}

impl Tier {
    pub async fn open(
        config: Config,
        settings: TierConfig,
        archive: Option<Arc<AppendService>>,
    ) -> Result<Arc<Self>> {
        Self::open_with_wal(config, settings, archive, None).await
    }
    pub async fn open_with_wal(
        config: Config,
        mut settings: TierConfig,
        archive: Option<Arc<AppendService>>,
        wal: Option<Arc<crate::wal::Wal>>,
    ) -> Result<Arc<Self>> {
        if let Some(wal) = &wal {
            ensure!(
                settings.directory.is_some()
                    && archive.is_some()
                    && wal.compatible_archive(settings.shards, &config),
                "WAL archive needs matching SSD shards and unlimited retention"
            );
        }
        config.validate()?;
        ensure!(
            (1..=32).contains(&settings.shards),
            "shard count must be 1–32"
        );
        ensure!(settings.state_bytes >= config.max_append_bytes + 4096 && settings.state_bytes <= 512 * 1024 * 1024,
            "the per-shard state quota must exceed the largest append by 4 KiB and be at most 512 MiB");
        ensure!(
            settings.drain_batch_bytes <= 64 * 1024 * 1024,
            "the drain batch limit must be at most 64 MiB"
        );
        ensure!(
            (1..=256).contains(&settings.drain_batch_records),
            "the drain batch record limit must be 1–256"
        );
        ensure!(
            settings.archive_id.is_some() == archive.is_some(),
            "missing archive identity"
        );
        ensure!(settings.node_id > 0, "node ID must be positive");
        if !settings.peers.is_empty() {
            ensure!(
                settings.directory.is_some() && archive.is_some(),
                "replicated groups require SSD storage and an archive bucket"
            );
            ensure!(
                (2..=9).contains(&settings.peers.len())
                    && settings.peers.contains_key(&settings.node_id)
                    && !settings.peers.contains_key(&0),
                "Raft peers must include this node and one to eight other positive node IDs"
            );
            ensure!(
                settings.peer_token.as_ref().is_some_and(
                    |s| !s.is_empty() && HeaderValue::from_str(&format!("Bearer {s}")).is_ok()
                ),
                "a valid APPEND_RAFT_TOKEN is required for cluster traffic"
            );
            for address in settings.peers.values_mut() {
                let url = reqwest::Url::parse(address).context("parsing a Raft peer origin")?;
                let loopback = match url.host_str() {
                    Some("localhost") => true,
                    Some(host) => host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback()),
                    None => false,
                };
                ensure!((url.scheme() == "https" || (url.scheme() == "http" && loopback))
                    && url.host().is_some() && url.path() == "/" && url.query().is_none()
                    && url.fragment().is_none() && url.username().is_empty() && url.password().is_none(),
                    "Raft peer origins must use HTTPS or loopback HTTP and have no path or credentials");
                *address = url.origin().ascii_serialization();
            }
            let origins: std::collections::BTreeSet<_> = settings.peers.values().collect();
            ensure!(
                origins.len() == settings.peers.len(),
                "each voter must have a distinct origin"
            );
        }
        let voters = if settings.peers.is_empty() {
            vec![settings.node_id]
        } else {
            settings.peers.keys().copied().collect()
        };
        let limits = Limits::new(&config, settings.state_bytes);
        let identity = digest_hex(&serde_json::to_vec(&(
            if wal.is_some() {
                "s3-append-tier-wal-v1"
            } else {
                "s3-append-tier-v1"
            },
            &config.prefix,
            settings.shards,
            &limits,
            &voters,
            &settings.peers,
            &settings.archive_id,
        ))?);
        let directory_lock = settings
            .directory
            .as_ref()
            .map(|directory| -> Result<_> {
                fs::create_dir_all(directory)?;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(directory.join("replica.lock"))?;
                file.try_lock()
                    .with_context(|| format!("locking {}", directory.display()))?;
                Ok(Arc::new(file))
            })
            .transpose()?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .read_timeout(Duration::from_secs(35))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let (outbound, receive) = mpsc::channel(64);
        let mut groups = Vec::with_capacity(settings.shards);
        for group in 0..settings.shards {
            let path = settings
                .directory
                .as_ref()
                .map(|dir| dir.join(format!("shard-{group}.sqlite")));
            let lock = directory_lock.clone();
            let identity = format!("{identity}:{}:{group}", settings.node_id);
            let voters = voters.clone();
            let limits = limits.clone();
            let node_id = settings.node_id;
            let (events, queue) = mpsc::channel(128);
            let leader = Arc::new(AtomicU64::new(0));
            let metrics = leader.clone();
            let queued = Arc::new(AtomicUsize::new(0));
            let waiting = queued.clone();
            let in_memory = path.is_none();
            let outbound = outbound.clone();
            let (started, wait) = oneshot::channel();
            std::thread::Builder::new()
                .name(format!("append-raft-{group}"))
                .spawn(move || {
                    let _lock = lock;
                    let replica =
                        Store::open(path.as_deref(), voters.clone(), limits.clone(), &identity)
                            .and_then(|store| Replica::new(node_id, store, &limits));
                    let shard = replica.and_then(|replica| {
                        let mut shard = Shard {
                            replica,
                            group,
                            writes: BTreeMap::new(),
                            reads: BTreeMap::new(),
                            ticket: 0,
                            network: outbound,
                            leader: metrics,
                        };
                        if voters.len() == 1 {
                            shard.replica.campaign()?;
                        }
                        shard.settle()?;
                        Ok(shard)
                    });
                    let shard = match shard {
                        Ok(shard) => shard,
                        Err(error) => {
                            let _ = started.send(Err(error));
                            return;
                        }
                    };
                    let shard = Arc::new(Mutex::new(Some(shard)));
                    let _ = started.send(Ok(shard.clone()));
                    run_group(&shard, queue, &waiting);
                })?;
            let shard = wait.await??;
            groups.push(Arc::new(Group {
                events,
                queued,
                shard,
                in_memory,
                leader,
            }));
        }
        let tier = Arc::new(Self {
            config,
            recover_from_archive: archive.is_some() && settings.directory.is_none(),
            archive,
            wal,
            drain_batch_bytes: settings.drain_batch_bytes,
            drain_batch_records: settings.drain_batch_records,
            groups,
            node_id: settings.node_id,
            peers: settings.peers,
            peer_token: settings.peer_token.map(Into::into),
            identity,
            max_rpc_bytes: settings.state_bytes + 8192,
            rpc_permits: Semaphore::new(8),
            client,
        });
        tokio::spawn(tick(Arc::downgrade(&tier)));
        tokio::spawn(send_messages(Arc::downgrade(&tier), receive));
        if tier.archive.is_some() {
            for group in 0..settings.shards {
                tokio::spawn(drain(Arc::downgrade(&tier), group));
            }
        }
        Ok(tier)
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    fn group(&self, key: &str) -> &Arc<Group> {
        &self.groups[super::shard_index(key, self.groups.len())]
    }

    pub(crate) fn target(&self, key: &str) -> Result<Option<u64>, ProxyError> {
        let leader = self.group(key).leader.load(Ordering::Relaxed);
        if leader == self.node_id || self.peers.is_empty() {
            Ok(None)
        } else if self.peers.contains_key(&leader) {
            Ok(Some(leader))
        } else {
            Err(ProxyError::Unavailable)
        }
    }

    async fn import_archived(&self, key: &str) -> Result<(), ProxyError> {
        let Some(archive) = self.archive.as_ref() else {
            return Ok(());
        };
        let group = self.group(key);
        if group
            .ask(self.config.io_timeout, |reply| {
                Event::Contains(key.to_owned(), reply)
            })
            .await?
        {
            return Ok(());
        }
        match archive.snapshot(key).await {
            Ok(snapshot) => {
                group
                    .ask(self.config.append_timeout, |reply| {
                        Event::Write(
                            Command::ImportArchive {
                                key: key.to_owned(),
                                manifest: snapshot.manifest,
                            },
                            reply,
                        )
                    })
                    .await?;
            }
            Err(ProxyError::NotFound) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    pub async fn append(
        &self,
        key: &str,
        request_id: &str,
        payload: Bytes,
        expected_offset: Option<u64>,
    ) -> Result<AppendReply, ProxyError> {
        validate_object_key(key).map_err(crate::core_error)?;
        validate_request_id(request_id).map_err(crate::core_error)?;
        if payload.len() > self.config.max_append_bytes {
            return Err(ProxyError::TooLarge);
        }
        if self.recover_from_archive {
            self.import_archived(key).await?;
        }
        self.group(key)
            .ask(self.config.append_timeout, |reply| {
                Event::Write(
                    Command::Append {
                        key: key.to_owned(),
                        request_id: request_id.to_owned(),
                        payload,
                        expected_offset,
                    },
                    reply,
                )
            })
            .await?
            .ok_or(ProxyError::Corrupt)
    }

    pub(crate) async fn retire(&self, key: &str, etag: Option<&str>) -> Result<(), ProxyError> {
        if self.wal.is_some() {
            return Err(ProxyError::Invalid(
                "retirement unavailable for shared WAL".into(),
            ));
        }
        if self.recover_from_archive {
            match self.import_archived(key).await {
                Err(ProxyError::Retired) => return Ok(()),
                result => result?,
            }
        }
        // A separate archive collector may already have retired a drained
        // object before the local confirmation committed.
        let require_archived = match &self.archive {
            Some(archive) => !matches!(archive.head(key).await, Err(ProxyError::Retired)),
            None => false,
        };
        self.group(key)
            .ask(self.config.append_timeout, |reply| {
                Event::Write(
                    Command::Retire {
                        key: key.to_owned(),
                        etag: etag.map(str::to_owned),
                        require_archived,
                    },
                    reply,
                )
            })
            .await?;
        Ok(())
    }

    pub async fn snapshot(&self, key: &str) -> Result<Manifest, ProxyError> {
        Ok(self.record(key).await?.manifest.clone())
    }

    pub(crate) async fn record(&self, key: &str) -> Result<Arc<Record>, ProxyError> {
        validate_object_key(key).map_err(crate::core_error)?;
        if self.recover_from_archive {
            self.import_archived(key).await?;
        }
        self.group(key)
            .ask(self.config.io_timeout, |reply| {
                Event::Read(key.to_owned(), reply)
            })
            .await
    }

    pub fn read_manifest(
        &self,
        key: &str,
        manifest: Manifest,
        range: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        let etag = manifest_etag(&manifest)?;
        self.read_committed(key, &manifest, etag, range)
    }

    pub(crate) fn read_committed(
        &self,
        key: &str,
        manifest: &Manifest,
        etag: String,
        range: Option<&str>,
    ) -> Result<ReadResult, ProxyError> {
        let group = self.group(key).clone();
        let key = Arc::<str>::from(key);
        let archive = self.archive.clone();
        let wal = self.wal.clone();
        let selection = crate::parse_range(range, manifest.length)?;
        let archived_snapshot = Arc::new(tokio::sync::Mutex::new(
            None::<(u64, Vec<append_core::Entry>)>,
        ));
        let io_timeout = self.config.io_timeout;
        read_entries(
            manifest.length,
            &manifest.entries,
            etag,
            range,
            &self.config,
            // The group also commits, and more reads at once would get in the way.
            |_| self.config.prefetch,
            move |generation, entry| {
                let key = key.clone();
                let group = group.clone();
                let archive = archive.clone();
                let archived_snapshot = archived_snapshot.clone();
                let wal = wal.clone();
                let selection = selection.clone();
                async move {
                    let local = group
                        .ask(io_timeout, |reply| {
                            Event::Payload(key.to_string(), generation, reply)
                        })
                        .await?;
                    match local {
                        Some(bytes) => Ok(bytes),
                        None => {
                            if let Some(wal) = wal {
                                let range = format!(
                                    "bytes={}-{}",
                                    entry.offset,
                                    entry.offset + entry.length - 1
                                );
                                let read = wal.read(&key, Some(&range)).await?;
                                use futures::TryStreamExt;
                                return Ok(Bytes::from(
                                    read.stream.try_collect::<Vec<_>>().await?.concat(),
                                ));
                            }
                            let archive = archive.ok_or(ProxyError::Corrupt)?;
                            // Local manifests retain their original receipt and
                            // validator even when the remote layout is packed.
                            let archived = if entry.packed_segment().is_some() {
                                entry
                            } else {
                                let mut cached = archived_snapshot.lock().await;
                                if cached.as_ref().is_none_or(|(last, _)| *last < generation) {
                                    let root = Arc::unwrap_or_clone(archive.head(&key).await?.root);
                                    let last = root.generation;
                                    let entries = root.entries(&archive, selection, None).await?;
                                    *cached = Some((last, entries));
                                }
                                // A range may skip entire old metadata pages. Look up
                                // by absolute byte position in the selected window.
                                let (last, entries) = cached.as_ref().ok_or(ProxyError::Corrupt)?;
                                let index = entries
                                    .binary_search_by_key(&entry.offset, |e| e.offset)
                                    .map_err(|_| ProxyError::Corrupt)?;
                                let stored = &entries[index];
                                if *last < generation
                                    || stored.request_id != entry.request_id
                                    || stored.length != entry.length
                                    || stored.offset != entry.offset
                                    || stored.expected_offset != entry.expected_offset
                                    || stored.sha256 != entry.sha256
                                {
                                    return Err(ProxyError::Corrupt);
                                }
                                stored.clone()
                            };
                            archive.segment_bytes(&archived).await
                        }
                    }
                }
            },
        )
    }

    pub fn router(
        self: Arc<Self>,
        bearer: Option<String>,
        max_inflight: usize,
        replica_only: bool,
    ) -> Router {
        self.router_with_retirement(bearer, max_inflight, replica_only, false)
    }

    pub fn router_with_retirement(
        self: Arc<Self>,
        bearer: Option<String>,
        max_inflight: usize,
        replica_only: bool,
        allow_retire: bool,
    ) -> Router {
        let mut router = Router::new();
        if !replica_only {
            router = router.merge(crate::tier_routes(
                self.clone(),
                bearer,
                max_inflight,
                false,
                allow_retire,
            ));
        }
        if let Some(token) = self.peer_token.as_ref() {
            router = router
                .merge(crate::tier_routes(
                    self.clone(),
                    Some(token.to_string()),
                    max_inflight,
                    true,
                    allow_retire,
                ))
                .merge(
                    Router::new()
                        .route(PEER_ROUTE, post(receive_message))
                        .with_state(self),
                );
        }
        router
    }

    pub(crate) fn check_peer(&self, headers: &HeaderMap) -> Result<(), ProxyError> {
        authenticate(headers, &self.peer_token)?;
        if headers
            .get(IDENTITY_HEADER)
            .and_then(|header| header.to_str().ok())
            != Some(&self.identity)
        {
            return Err(ProxyError::Unauthorized);
        }
        Ok(())
    }

    pub(crate) async fn forward(
        &self,
        target: u64,
        key: &str,
        request: Request,
        permit: OwnedSemaphorePermit,
    ) -> Result<Response, ProxyError> {
        let (parts, body) = request.into_parts();
        let path = hex::encode(key);
        let peer = self.peers.get(&target).ok_or(ProxyError::Unavailable)?;
        let token = self.peer_token.as_ref().ok_or(ProxyError::Unavailable)?;
        let mut call = self
            .client
            .request(parts.method.clone(), format!("{peer}/_raft/object/{path}"))
            .bearer_auth(token)
            .header(IDENTITY_HEADER, &self.identity);
        for name in [
            "append-offset",
            "idempotency-key",
            "range",
            "if-none-match",
            "if-match",
            "prefer",
        ] {
            if let Some(value) = parts.headers.get(name) {
                call = call.header(name, value);
            }
        }
        if parts.method == Method::POST {
            call = call.body(reqwest::Body::wrap_stream(body.into_data_stream()));
        }
        let response = call.send().await.map_err(|_| ProxyError::Unavailable)?;
        let mut output = Response::builder().status(response.status());
        for name in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::ETAG,
            header::RETRY_AFTER,
        ] {
            if let Some(value) = response.headers().get(&name) {
                output = output.header(name, value);
            }
        }
        let body = if parts.method == Method::HEAD {
            Body::empty()
        } else {
            let stream = futures::stream::unfold(
                (response.bytes_stream().boxed(), permit),
                |(mut stream, permit)| async {
                    stream.next().await.map(|next| (next, (stream, permit)))
                },
            );
            Body::from_stream(stream)
        };
        output.body(body).map_err(|_| ProxyError::Unavailable)
    }
}

type WriteReplies = BTreeMap<Position, Answer<Option<AppendReply>>>;
type ReadReplies = BTreeMap<u64, (String, Answer<Arc<Record>>)>;

/// A replica and the requests that wait for it.
struct Shard {
    replica: Replica,
    group: usize,
    writes: WriteReplies,
    reads: ReadReplies,
    ticket: u64,
    network: mpsc::Sender<Outbound>,
    leader: Arc<AtomicU64>,
}

/// Handle events in one Raft round. A failure stops the shard for good.
fn advance(shard: &mut Option<Shard>, events: impl IntoIterator<Item = Event>) {
    let Some(running) = shard else { return };
    let result = events
        .into_iter()
        .try_for_each(|event| running.accept(event))
        .and_then(|()| running.settle());
    if let Err(error) = result {
        tracing::error!(group = running.group, %error, "Raft group stopped");
        running.leader.store(0, Ordering::Relaxed);
        *shard = None;
    }
}

fn run_group(
    shard: &Mutex<Option<Shard>>,
    mut events: mpsc::Receiver<Event>,
    queued: &AtomicUsize,
) {
    while let Some(event) = events.blocking_recv() {
        let Ok(mut shard) = shard.lock() else { return };
        // One round, and so one sync, covers all that arrived during the last.
        let mut weight = event.weight();
        let mut batch = vec![event];
        while weight < MAX_ROUND_BYTES {
            let Ok(event) = events.try_recv() else { break };
            weight += event.weight();
            batch.push(event);
        }
        queued.fetch_sub(batch.len(), Ordering::SeqCst);
        advance(&mut shard, batch);
        if shard.is_none() {
            return;
        }
    }
}

impl Shard {
    fn accept(&mut self, event: Event) -> Result<()> {
        let replica = &mut self.replica;
        match event {
            Event::Tick => replica.tick(),
            Event::Peer(message) => {
                if let Err(error) = replica.step(message) {
                    tracing::debug!(group = self.group, %error, "Raft discarded a peer message");
                }
            }
            Event::Transport {
                to,
                snapshot,
                delivered,
            } => replica.transport_result(to, snapshot, delivered),
            Event::Write(command, reply) => {
                let refusal = replica.is_leader().then(|| replica.store.refusal(&command));
                if let Some(error) = refusal.flatten() {
                    let _ = reply.send(Err(error));
                    return Ok(());
                }
                let mut position = replica.propose(&command)?;
                if position.is_none() && replica.is_leader() {
                    // Raft limits what one round may hold, so end this one.
                    self.settle()?;
                    position = self.replica.propose(&command)?;
                }
                if let Some(position) = position {
                    self.writes.insert(position, reply);
                } else {
                    let _ = reply.send(Err(ProxyError::Unavailable));
                }
            }
            Event::Read(key, reply) => {
                self.ticket = self
                    .ticket
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("read ticket exhausted"))?;
                if replica.begin_read(self.ticket) {
                    self.reads.insert(self.ticket, (key, reply));
                } else {
                    let _ = reply.send(Err(ProxyError::Unavailable));
                }
            }
            Event::Contains(key, reply) => {
                let _ = reply.send(Ok(replica.store.contains(&key)?));
            }
            Event::Payload(key, generation, reply) => {
                let _ = reply.send(Ok(replica.store.pending(&key, generation)?));
            }
            Event::Drain(after, max_bytes, max_records, reply) => {
                let next = if replica.is_leader() {
                    replica
                        .store
                        .next_drain_batch(&after, max_bytes, max_records)?
                } else {
                    None
                };
                let _ = reply.send(Ok(next));
            }
        }
        Ok(())
    }

    /// Complete what Raft has ready, and answer the requests it completes.
    fn settle(&mut self) -> Result<()> {
        let replica = &mut self.replica;
        let output = replica.poll()?;
        self.leader.store(replica.leader(), Ordering::Relaxed);
        for message in output.messages {
            let to = message.to;
            let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
            let group = self.group;
            if self.network.try_send(Outbound { group, message }).is_err() {
                replica.transport_result(to, snapshot, false);
            }
        }
        for (position, result) in output.writes {
            if let Some(reply) = self.writes.remove(&position) {
                let _ = reply.send(result);
            }
        }
        for ticket in output.reads {
            if let Some((key, reply)) = self.reads.remove(&ticket) {
                let record = match replica.store.record(&key)? {
                    Some(r) if r.manifest.generation == 0 => Err(ProxyError::Retired),
                    other => other.ok_or(ProxyError::NotFound),
                };
                let _ = reply.send(record);
            }
        }
        if !replica.is_leader() {
            self.writes.clear();
            self.reads.clear();
            replica.discard_reads();
        } else {
            self.writes.retain(|_, reply| !reply.is_closed());
            self.reads.retain(|_, (_, reply)| !reply.is_closed());
        }
        Ok(())
    }
}

async fn tick(tier: Weak<Tier>) {
    let mut clock = interval(TICK);
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        clock.tick().await;
        let Some(tier) = tier.upgrade() else { return };
        for group in &tier.groups {
            let _ = group.submit(Event::Tick);
        }
    }
}

async fn receive_message(
    State(tier): State<Arc<Tier>>,
    HttpPath(group): HttpPath<usize>,
    request: Request,
) -> Result<impl IntoResponse, ProxyError> {
    tier.check_peer(request.headers())?;
    let group = tier.groups.get(group).ok_or(ProxyError::NotFound)?;
    let _permit = tier
        .rpc_permits
        .try_acquire()
        .map_err(|_| ProxyError::Unavailable)?;
    let bytes = timeout(
        RPC_DEADLINE,
        to_bytes(request.into_body(), tier.max_rpc_bytes),
    )
    .await
    .map_err(|_| ProxyError::RequestTimeout)?
    .map_err(|_| ProxyError::TooLarge)?;
    let msg = Message::parse_from_bytes(&bytes)
        .map_err(|_| ProxyError::Invalid("invalid Raft message".into()))?;
    if msg.to != tier.node_id || msg.from == tier.node_id || !tier.peers.contains_key(&msg.from) {
        return Err(ProxyError::Unauthorized);
    }
    group.submit(Event::Peer(msg))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn send_messages(tier: Weak<Tier>, mut receive: mpsc::Receiver<Outbound>) {
    let permits = Arc::new(Semaphore::new(32));
    while let Some(outbound) = receive.recv().await {
        let Some(tier) = tier.upgrade() else { return };
        let Outbound { group, message } = outbound;
        let to = message.to;
        let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
        let Some(peer) = tier.peers.get(&to) else {
            continue;
        };
        let Some(token) = tier.peer_token.as_ref() else {
            continue;
        };
        let replica = tier.groups[group].clone();
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            replica
                .report(Event::Transport {
                    to,
                    snapshot,
                    delivered: false,
                })
                .await;
            continue;
        };
        let call = tier
            .client
            .post(format!("{peer}/_raft/message/{group}"))
            .bearer_auth(token)
            .header(IDENTITY_HEADER, &tier.identity)
            .timeout(RPC_DEADLINE);
        tokio::spawn(async move {
            let _permit = permit;
            let delivered = match message.write_to_bytes() {
                Ok(body) => call
                    .body(body)
                    .send()
                    .await
                    .is_ok_and(|r| r.status() == StatusCode::NO_CONTENT),
                Err(_) => false,
            };
            if snapshot || !delivered {
                replica
                    .report(Event::Transport {
                        to,
                        snapshot,
                        delivered,
                    })
                    .await;
            }
        });
    }
}

async fn drain(tier: Weak<Tier>, shard: usize) {
    let mut after = String::new();
    loop {
        let delay = {
            let Some(tier) = tier.upgrade() else { return };
            drain_next(&tier, shard, &mut after).await
        };
        if delay {
            sleep(IDLE_DRAIN).await;
        }
    }
}

// Rotate through object keys so a mismatched or temporarily failing archive
// record cannot starve healthy keys in the same shard.
async fn drain_next(tier: &Tier, shard: usize, after: &mut String) -> bool {
    let group = &tier.groups[shard];
    let Some(archive) = tier.archive.as_ref() else {
        return true;
    };
    if group.leader.load(Ordering::Relaxed) != tier.node_id {
        after.clear();
        return true;
    }
    let Ok(batch) = group
        .ask(tier.config.io_timeout, |reply| {
            Event::Drain(
                after.clone(),
                tier.drain_batch_bytes,
                tier.drain_batch_records,
                reply,
            )
        })
        .await
    else {
        return true;
    };
    let Some(batch) = batch else {
        let was_at_start = after.is_empty();
        after.clear();
        return was_at_start;
    };
    after.clone_from(&batch[0].key);
    if let Some(wal) = &tier.wal {
        // A single leader gathers consecutive per-key prefixes from the same
        // Raft shard. Replays after takeover must match every local receipt.
        let mut bytes = batch.iter().map(|r| r.payload.len()).sum::<usize>();
        let mut count = batch.len();
        let mut batches = vec![batch];
        while count < tier.drain_batch_records && bytes < tier.drain_batch_bytes {
            let Ok(Some(next)) = group
                .ask(tier.config.io_timeout, |reply| {
                    Event::Drain(
                        after.clone(),
                        tier.drain_batch_bytes - bytes,
                        tier.drain_batch_records - count,
                        reply,
                    )
                })
                .await
            else {
                break;
            };
            let extra = next.iter().map(|r| r.payload.len()).sum::<usize>();
            if bytes + extra > tier.drain_batch_bytes {
                break;
            }
            bytes += extra;
            count += next.len();
            after.clone_from(&next[0].key);
            batches.push(next);
        }
        let confirmations =
            futures::future::join_all(batches.into_iter().map(|records| async move {
                let first = &records[0];
                let mut lines = Vec::with_capacity(records.len());
                for record in &records {
                    if digest_hex(&record.payload) != record.sha256 {
                        return Err(ProxyError::Corrupt);
                    }
                    lines.push(crate::wal::Line {
                        id: record.receipt.request_id.clone(),
                        offset: record.expected_offset,
                        payload: record.payload.clone(),
                        committed: Some(record.receipt.clone()),
                    });
                }
                wal.submit(&first.key, lines).await?;
                let command = Command::ArchivedBatch {
                    key: first.key.clone(),
                    first: first.receipt.generation,
                    last: records.last().unwrap().receipt.generation,
                };
                group
                    .ask(tier.config.append_timeout, |reply| {
                        Event::Write(command, reply)
                    })
                    .await
            }))
            .await;
        return confirmations.iter().any(Result::is_err);
    }
    match super::archive::publish(archive, &batch).await {
        Ok(command) => group
            .ask(tier.config.append_timeout, |reply| {
                Event::Write(command, reply)
            })
            .await
            .is_err(),
        Err(error) => {
            tracing::warn!(shard, %error, "S3 drain will retry");
            true
        }
    }
}
