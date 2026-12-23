//! Wire-contract emulator exercised through the real object_store AmazonS3
//! client. It checks request signing/header presence and CAS semantics, but is
//! not an AWS service qualification or a cryptographic SigV4 implementation.
use append_proxy::{AppendService, Config};
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    ClientOptions, RetryConfig,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{Barrier, Mutex};

#[derive(Default)]
struct WireState {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    generation: AtomicU64,
    create_conditions: AtomicUsize,
    update_conditions: AtomicUsize,
    rejected_conditions: AtomicUsize,
    signed_requests: AtomicUsize,
    metadata_read: AtomicU64,
    metadata_written: AtomicU64,
    snapshot_gets: AtomicUsize,
    snapshot_puts: AtomicUsize,
    reject_snapshot_writes: AtomicBool,
    offline: AtomicBool,
    reject_manifest_writes: AtomicBool,
    fail_after_manifest_commit: AtomicBool,
    fail_resolution_after_commit: AtomicBool,
    fail_next_manifest_read: AtomicBool,
    read_gate: Mutex<Option<Arc<Barrier>>>,
    gated_reads_remaining: AtomicUsize,
}
fn xml(status: StatusCode, code: &str) -> Response {
    (status, [(header::CONTENT_TYPE,"application/xml")], format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>wire fixture</Message></Error>")).into_response()
}
async fn wire(State(state): State<Arc<WireState>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if !parts
        .headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("AWS4-HMAC-SHA256 "))
    {
        return xml(StatusCode::FORBIDDEN, "AccessDenied");
    }
    state.signed_requests.fetch_add(1, Ordering::Relaxed);
    if state.offline.load(Ordering::Relaxed) {
        return xml(StatusCode::SERVICE_UNAVAILABLE, "InternalError");
    }
    let key = parts.uri.path().to_owned();
    if !key.starts_with("/test-bucket/") {
        return xml(StatusCode::NOT_FOUND, "NoSuchBucket");
    }
    let snapshot = key.contains("/snapshots/");
    let metadata = snapshot || key.ends_with("/manifest.json");
    if parts.method == Method::PUT {
        if snapshot && state.reject_snapshot_writes.load(Ordering::Relaxed) {
            return xml(StatusCode::SERVICE_UNAVAILABLE, "InternalError");
        }
        if key.ends_with("/manifest.json") && state.reject_manifest_writes.load(Ordering::Relaxed) {
            return xml(StatusCode::SERVICE_UNAVAILABLE, "InternalError");
        }
        let bytes = match to_bytes(body, 16 * 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => return xml(StatusCode::PAYLOAD_TOO_LARGE, "EntityTooLarge"),
        };
        if metadata {
            state
                .metadata_written
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        if snapshot {
            state.snapshot_puts.fetch_add(1, Ordering::Relaxed);
        }
        let mut objects = state.objects.lock().await;
        let current = objects.get(&key);
        let accepted = if let Some(condition) = parts.headers.get(header::IF_NONE_MATCH) {
            state.create_conditions.fetch_add(1, Ordering::Relaxed);
            condition == "*" && current.is_none()
        } else if let Some(condition) = parts.headers.get(header::IF_MATCH) {
            state.update_conditions.fetch_add(1, Ordering::Relaxed);
            current.is_some_and(|(_, etag)| condition.as_bytes() == etag.as_bytes())
        } else {
            return xml(StatusCode::BAD_REQUEST, "MissingConditionalWrite");
        };
        if !accepted {
            state.rejected_conditions.fetch_add(1, Ordering::Relaxed);
            return xml(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
        }
        // Deliberately opaque, non-MD5 ETags exercise exact version transport.
        let etag = format!(
            "\"opaque-generation-{}\"",
            state.generation.fetch_add(1, Ordering::Relaxed)
        );
        objects.insert(key.clone(), (bytes, etag.clone()));
        drop(objects);
        if key.ends_with("/manifest.json")
            && state
                .fail_after_manifest_commit
                .swap(false, Ordering::Relaxed)
        {
            if state
                .fail_resolution_after_commit
                .swap(false, Ordering::Relaxed)
            {
                state.fail_next_manifest_read.store(true, Ordering::Relaxed);
            }
            return xml(StatusCode::SERVICE_UNAVAILABLE, "InternalError");
        }
        let mut response = StatusCode::OK.into_response();
        response
            .headers_mut()
            .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
        return response;
    }
    if parts.method == Method::GET || parts.method == Method::HEAD {
        if key.ends_with("/manifest.json")
            && state.fail_next_manifest_read.swap(false, Ordering::Relaxed)
        {
            return xml(StatusCode::SERVICE_UNAVAILABLE, "InternalError");
        }
        if snapshot {
            state.snapshot_gets.fetch_add(1, Ordering::Relaxed);
        }
        let objects = state.objects.lock().await;
        let response = match objects.get(&key) {
            Some((bytes, etag)) => {
                let mut response = Response::new(Body::empty());
                let slice = if let Some(range) = parts.headers.get(header::RANGE) {
                    let raw = range.to_str().unwrap().strip_prefix("bytes=").unwrap();
                    let (start, end) = raw.split_once('-').unwrap();
                    let start: usize = start.parse().unwrap();
                    let end: usize = end.parse().unwrap();
                    assert!(start <= end && end < bytes.len());
                    *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                    response.headers_mut().insert(
                        header::CONTENT_RANGE,
                        HeaderValue::from_str(&format!("bytes {start}-{end}/{}", bytes.len()))
                            .unwrap(),
                    );
                    bytes.slice(start..=end)
                } else {
                    bytes.clone()
                };
                response.headers_mut().insert(
                    header::CONTENT_LENGTH,
                    HeaderValue::from_str(&slice.len().to_string()).unwrap(),
                );
                if parts.method != Method::HEAD {
                    if metadata {
                        state
                            .metadata_read
                            .fetch_add(slice.len() as u64, Ordering::Relaxed);
                    }
                    *response.body_mut() = Body::from(slice);
                }
                response
                    .headers_mut()
                    .insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
                response.headers_mut().insert(
                    header::LAST_MODIFIED,
                    HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
                );
                response
            }
            None => xml(StatusCode::NOT_FOUND, "NoSuchKey"),
        };
        drop(objects);
        // A test can pin two independent clients to the exact same version,
        // making the stale CAS race deterministic without changing the service.
        if key.ends_with("/manifest.json")
            && state
                .gated_reads_remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
        {
            let gate = state.read_gate.lock().await.clone().unwrap();
            gate.wait().await;
        }
        return response;
    }
    xml(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed")
}
struct Fixture {
    endpoint: String,
    state: Arc<WireState>,
    server: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn start() -> Self {
        let state = Arc::new(WireState::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new().fallback(wire).with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            endpoint,
            state,
            server,
        }
    }
    fn service(&self, config: Config) -> Arc<AppendService> {
        let store = AmazonS3Builder::new()
            .with_bucket_name("test-bucket")
            .with_region("us-east-1")
            .with_access_key_id("test-access")
            .with_secret_access_key("test-secret")
            .with_endpoint(&self.endpoint)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(true)
                    .with_timeout(Duration::from_secs(3)),
            )
            .with_retry(RetryConfig {
                max_retries: 0,
                retry_timeout: Duration::from_secs(3),
                ..Default::default()
            })
            .build()
            .unwrap();
        Arc::new(AppendService::new(Arc::new(store), config).unwrap())
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
async fn read(service: &AppendService, range: Option<&str>) -> Vec<u8> {
    service
        .read("shared/log", range)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_s3_client_conditional_writes_concurrency_snapshot_and_range() {
    let fixture = Fixture::start().await;
    let a = fixture.service(Config::default());
    let b = fixture.service(Config::default());
    let first = a
        .append("shared/log", "a", Bytes::from_static(b"abc"), Some(0))
        .await
        .unwrap();
    let pinned = a.snapshot("shared/log").await.unwrap();
    b.append("shared/log", "b", Bytes::from_static(b"defgh"), None)
        .await
        .unwrap();
    assert_eq!(read(&a, Some("bytes=2-5")).await, b"cdef");
    let old = a
        .read_snapshot(pinned, None)
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(old, b"abc");
    assert_eq!(
        a.append("shared/log", "a", Bytes::from_static(b"abc"), Some(0))
            .await
            .unwrap()
            .receipt,
        first.receipt
    );
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..12u32 {
        let service = if index % 2 == 0 { a.clone() } else { b.clone() };
        tasks.spawn(async move {
            service
                .append(
                    "shared/log",
                    &format!("parallel-{index}"),
                    Bytes::from_static(b"x"),
                    None,
                )
                .await
        });
    }
    while let Some(task) = tasks.join_next().await {
        task.unwrap().unwrap();
    }
    let manifest = a.snapshot("shared/log").await.unwrap().manifest;
    assert_eq!(manifest.entries.len(), 14);
    assert_eq!(manifest.length, 20);
    assert_eq!(read(&a, None).await, b"abcdefghxxxxxxxxxxxx");
    assert!(fixture.state.create_conditions.load(Ordering::Relaxed) > 0);
    assert!(fixture.state.update_conditions.load(Ordering::Relaxed) > 0);
    assert!(fixture.state.signed_requests.load(Ordering::Relaxed) > 0);
}
#[tokio::test]
async fn committed_write_with_lost_success_response_resolves_on_final_retry() {
    let fixture = Fixture::start().await;
    let service = fixture.service(Config {
        max_attempts: 1,
        ..Default::default()
    });
    fixture
        .state
        .fail_after_manifest_commit
        .store(true, Ordering::Relaxed);
    let first = service
        .append(
            "shared/log",
            "request-1",
            Bytes::from_static(b"once"),
            Some(0),
        )
        .await
        .unwrap();
    assert!(first.replayed);
    let repeated = service
        .append(
            "shared/log",
            "request-1",
            Bytes::from_static(b"once"),
            Some(0),
        )
        .await
        .unwrap();
    assert_eq!(first.receipt, repeated.receipt);
    assert_eq!(read(&service, None).await, b"once");
    assert_eq!(
        service
            .snapshot("shared/log")
            .await
            .unwrap()
            .manifest
            .entries
            .len(),
        1
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_expected_offsets_have_one_success() {
    let fixture = Fixture::start().await;
    let a = fixture.service(Config::default());
    let b = fixture.service(Config::default());
    *fixture.state.read_gate.lock().await = Some(Arc::new(Barrier::new(2)));
    fixture
        .state
        .gated_reads_remaining
        .store(2, Ordering::SeqCst);
    let (left, right) = tokio::join!(
        a.append("shared/log", "left", Bytes::from_static(b"L"), Some(0)),
        b.append("shared/log", "right", Bytes::from_static(b"R"), Some(0))
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert_eq!(a.snapshot("shared/log").await.unwrap().manifest.length, 1);
    assert_eq!(fixture.state.rejected_conditions.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn unresolved_commit_returns_retryable_error_and_same_id_recovers() {
    let fixture = Fixture::start().await;
    let service = fixture.service(Config {
        max_attempts: 1,
        ..Default::default()
    });
    fixture
        .state
        .fail_after_manifest_commit
        .store(true, Ordering::Relaxed);
    fixture
        .state
        .fail_resolution_after_commit
        .store(true, Ordering::Relaxed);
    let first = service
        .append(
            "shared/log",
            "request-1",
            Bytes::from_static(b"once"),
            Some(0),
        )
        .await;
    assert!(matches!(first, Err(append_proxy::ProxyError::Unavailable)));
    let recovered = service
        .append(
            "shared/log",
            "request-1",
            Bytes::from_static(b"once"),
            Some(0),
        )
        .await
        .unwrap();
    assert!(recovered.replayed);
    assert_eq!(recovered.receipt.offset, 0);
    assert_eq!(read(&service, None).await, b"once");
    assert_eq!(
        service
            .snapshot("shared/log")
            .await
            .unwrap()
            .manifest
            .entries
            .len(),
        1
    );
}

async fn eventually<T>(mut check: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("operation failed to make progress within 15 seconds")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ssd_stages_during_s3_outage_restarts_and_frees_space_after_drain() {
    use append_proxy::{
        tier::{Tier, TierConfig},
        ProxyError,
    };
    let fixture = Fixture::start().await;
    fixture.state.offline.store(true, Ordering::Relaxed);
    let config = Config {
        max_append_bytes: 1024,
        append_timeout: Duration::from_millis(500),
        ..Config::default()
    };
    let archive = fixture.service(config.clone());
    let directory = tempfile::tempdir().unwrap();
    let settings = || TierConfig {
        directory: Some(directory.path().to_path_buf()),
        node_id: 1,
        peers: BTreeMap::new(),
        peer_token: None,
        shards: 1,
        state_bytes: 5500,
        drain_batch_bytes: 0,
        drain_batch_records: 1,
        archive_id: Some(fixture.endpoint.clone()),
    };
    let service = Tier::open(config.clone(), settings(), Some(archive.clone()))
        .await
        .unwrap();
    let payload = Bytes::from(vec![b'x'; 1024]);
    let mut accepted = 0u64;
    for id in 0..8 {
        match service
            .append("ssd/log", &id.to_string(), payload.clone(), Some(id * 1024))
            .await
        {
            Ok(reply) => {
                assert_eq!(reply.receipt.offset, id * 1024);
                accepted += 1;
            }
            Err(ProxyError::Full) => break,
            Err(other) => panic!("unexpected staging failure: {other}"),
        }
    }
    assert!(
        (2..8).contains(&accepted),
        "outage did not exercise local capacity"
    );
    let before_restart = service.snapshot("ssd/log").await.unwrap();
    drop(service);
    let service = eventually(async || {
        Tier::open(config.clone(), settings(), Some(archive.clone()))
            .await
            .ok()
    })
    .await;
    let after_restart = service.snapshot("ssd/log").await.unwrap();
    assert_eq!(after_restart, before_restart);
    let pinned = service
        .read_manifest("ssd/log", after_restart, Some("bytes=1019-1028"))
        .unwrap();
    let retry = service
        .append("ssd/log", "0", payload.clone(), Some(0))
        .await
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.receipt.total_length, 1024);
    assert_eq!(
        service
            .read_manifest("ssd/log", before_restart, None)
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        vec![b'x'; (accepted * 1024) as usize]
    );

    fixture
        .state
        .fail_after_manifest_commit
        .store(true, Ordering::Relaxed);
    fixture.state.offline.store(false, Ordering::Relaxed);
    let unblocked = eventually(async || {
        service
            .append(
                "ssd/log",
                &accepted.to_string(),
                payload.clone(),
                Some(accepted * 1024),
            )
            .await
            .ok()
    })
    .await;
    assert_eq!(unblocked.receipt.offset, accepted * 1024);
    eventually(async || {
        let db = rusqlite::Connection::open(directory.path().join("shard-0.sqlite")).ok()?;
        let archived = db
            .query_row(
                "SELECT archived FROM objects WHERE key = 'ssd/log'",
                [],
                |r| r.get::<_, u64>(0),
            )
            .ok()?;
        (archived == accepted + 1).then_some(())
    })
    .await;
    assert!(!fixture
        .state
        .fail_after_manifest_commit
        .load(Ordering::Relaxed));
    assert_eq!(
        pinned
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        b"xxxxxxxxxx"
    );
    let stored = archive.snapshot("ssd/log").await.unwrap();
    assert_eq!(stored.manifest.length, (accepted + 1) * 1024);
    assert_eq!(stored.manifest.entries.len() as u64, accepted + 1);
}

struct Voters {
    children: Vec<Option<tokio::process::Child>>,
    origins: Vec<String>,
    directory: tempfile::TempDir,
}

impl Voters {
    async fn new() -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let origins = listeners
            .iter()
            .map(|listener| format!("http://{}", listener.local_addr().unwrap()))
            .collect();
        Self {
            children: vec![None, None, None],
            origins,
            directory: tempfile::tempdir().unwrap(),
        }
    }

    fn start(&mut self, voter: usize, endpoint: &str) {
        assert!(self.children[voter].is_none());
        let id = (voter + 1).to_string();
        let peers = self
            .origins
            .iter()
            .enumerate()
            .map(|(n, origin)| format!("{}={}", n + 1, origin))
            .collect::<Vec<_>>()
            .join(",");
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_append-proxy"));
        child
            .kill_on_drop(true)
            .env("AWS_ACCESS_KEY_ID", "test-access")
            .env("AWS_SECRET_ACCESS_KEY", "test-secret")
            .env_remove("AWS_SESSION_TOKEN")
            .env("APPEND_RAFT_TOKEN", "integration-peer-token")
            .env("APPEND_BEARER_TOKEN", "integration-public-token")
            .arg("--ssd-dir")
            .arg(self.directory.path().join(&id))
            .args([
                "--bucket",
                "test-bucket",
                "--region",
                "us-east-1",
                "--endpoint",
                endpoint,
                "--allow-http",
            ])
            .args([
                "--node-id",
                &id,
                "--raft-peers",
                &peers,
                "--raft-shards",
                "2",
                "--drain-batch-bytes",
                "4096",
                "--drain-batch-records",
                "8",
                "--listen",
                self.origins[voter].strip_prefix("http://").unwrap(),
            ]);
        if voter == 2 {
            child.arg("--raft-only");
        }
        self.children[voter] = Some(child.spawn().unwrap());
    }

    async fn stop(&mut self, voter: usize) {
        let mut child = self.children[voter].take().unwrap();
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_proxy_processes_keep_serving_on_a_majority_and_reject_minority_writes() {
    let fixture = Fixture::start().await;
    // Force initial reads and acknowledgment to come from the local replicas.
    fixture.state.offline.store(true, Ordering::Relaxed);
    let mut voters = Voters::new().await;
    for voter in 0..3 {
        voters.start(voter, &fixture.endpoint);
    }
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let object = |origin: &str| format!("{origin}/v1/objects/cluster%20test/%E2%98%83");
    let post = |url: String, id: &'static str, body: &'static str| {
        http.post(url)
            .bearer_auth("integration-public-token")
            .header("Idempotency-Key", id)
            .body(body)
    };
    let get = |url: String| http.get(url).bearer_auth("integration-public-token");
    let first = eventually(async || {
        let response = post(object(&voters.origins[0]), "record-a", "hello")
            .send()
            .await
            .ok()?;
        response.status().is_success().then_some(response)
    })
    .await;
    let first: serde_json::Value = serde_json::from_slice(&first.bytes().await.unwrap()).unwrap();
    assert_eq!(first["receipt"]["offset"], 0);
    let at_other = get(object(&voters.origins[1])).send().await.unwrap();
    assert_eq!(at_other.status(), StatusCode::OK);
    assert_eq!(at_other.bytes().await.unwrap(), "hello");
    assert_eq!(
        get(object(&voters.origins[2]))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    voters.stop(0).await;
    let second = eventually(async || {
        let response = post(object(&voters.origins[1]), "record-b", " world")
            .send()
            .await
            .ok()?;
        response.status().is_success().then_some(response)
    })
    .await;
    let second: serde_json::Value = serde_json::from_slice(&second.bytes().await.unwrap()).unwrap();
    assert_eq!(second["receipt"]["offset"], 5);

    voters.stop(2).await;
    let (minority_write, minority_read) = tokio::join!(
        post(object(&voters.origins[1]), "record-c", "!").send(),
        get(object(&voters.origins[1])).send(),
    );
    assert!(!minority_write.is_ok_and(|response| response.status().is_success()));
    assert!(!minority_read.is_ok_and(|response| response.status().is_success()));
    voters.start(0, &fixture.endpoint);
    let third = eventually(async || {
        let response = post(object(&voters.origins[0]), "record-c", "!")
            .send()
            .await
            .ok()?;
        response.status().is_success().then_some(response)
    })
    .await;
    let third: serde_json::Value = serde_json::from_slice(&third.bytes().await.unwrap()).unwrap();
    assert_eq!(third["receipt"]["offset"], 11);
    let replayed = post(object(&voters.origins[1]), "record-a", "hello")
        .send()
        .await
        .unwrap();
    assert_eq!(replayed.status(), StatusCode::OK);
    let replayed: serde_json::Value =
        serde_json::from_slice(&replayed.bytes().await.unwrap()).unwrap();
    assert_eq!(replayed["receipt"], first["receipt"]);
    let range = get(object(&voters.origins[1]))
        .header(header::RANGE, "bytes=4-7")
        .send()
        .await
        .unwrap();
    assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(range.bytes().await.unwrap(), "o wo");

    fixture.state.offline.store(false, Ordering::Relaxed);
    let archive = fixture.service(Config::default());
    let manifest = eventually(async || {
        let snapshot = archive.snapshot("cluster test/☃").await.ok()?;
        (snapshot.manifest.length == 12).then_some(snapshot.manifest)
    })
    .await;
    assert_eq!(
        manifest
            .entries
            .iter()
            .map(|entry| entry.request_id.as_str())
            .collect::<Vec<_>>(),
        ["record-a", "record-b", "record-c"]
    );
    let from_s3 = archive
        .read("cluster test/☃", None)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(from_s3, b"hello world!");
    // An in-flight drain can already have selected an earlier prefix when S3
    // recovers. The backlog still exercises pack publication after failover.
    assert!(manifest
        .entries
        .iter()
        .any(|entry| entry.packed_segment().is_some()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn memory_tier_recovers_archived_prefix_and_original_receipt_after_restart() {
    use append_proxy::tier::{Tier, TierConfig};
    let fixture = Fixture::start().await;
    let config = Config::default();
    let archive = fixture.service(config.clone());
    let settings = || TierConfig {
        directory: None,
        node_id: 1,
        peers: BTreeMap::new(),
        peer_token: None,
        shards: 1,
        state_bytes: 64 * 1024 * 1024,
        drain_batch_bytes: 0,
        drain_batch_records: 1,
        archive_id: Some(fixture.endpoint.clone()),
    };
    let tier = Tier::open(config.clone(), settings(), Some(archive.clone()))
        .await
        .unwrap();
    let first = tier
        .append(
            "memory/log",
            "before",
            Bytes::from_static(b"first"),
            Some(0),
        )
        .await
        .unwrap();
    let _ = eventually(async || archive.snapshot("memory/log").await.ok()).await;
    drop(tier);

    let tier = Tier::open(config, settings(), Some(archive.clone()))
        .await
        .unwrap();
    let recovered = tier.snapshot("memory/log").await.unwrap();
    // Once hydrated, the boundary and original receipts remain local during an outage.
    fixture.state.offline.store(true, Ordering::Relaxed);
    let retry = tier
        .append(
            "memory/log",
            "before",
            Bytes::from_static(b"first"),
            Some(0),
        )
        .await
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.receipt, first.receipt);
    let second = tier
        .append("memory/log", "after", Bytes::from_static(b" next"), Some(5))
        .await
        .unwrap();
    assert_eq!(second.receipt.offset, 5);
    let current = tier.snapshot("memory/log").await.unwrap();
    let local_suffix = tier
        .read_manifest("memory/log", current.clone(), Some("bytes=5-9"))
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(local_suffix, b" next");

    // Permit cold reads while holding the second record in the local tier.
    fixture
        .state
        .reject_manifest_writes
        .store(true, Ordering::Relaxed);
    fixture.state.offline.store(false, Ordering::Relaxed);
    let pinned = tier
        .read_manifest("memory/log", recovered, None)
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(pinned, b"first");
    let hybrid = tier
        .read_manifest("memory/log", current.clone(), Some("bytes=3-7"))
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(hybrid, b"st ne");
    let all = tier
        .read_manifest("memory/log", current, None)
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(all, b"first next");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drain_packs_backlog_with_bounded_writes_and_preserves_receipts() {
    use append_proxy::tier::{Tier, TierConfig};

    let fixture = Fixture::start().await;
    fixture.state.offline.store(true, Ordering::Relaxed);
    let config = Config {
        max_attempts: 1,
        prefetch: 1,
        ..Config::default()
    };
    let archive = fixture.service(config.clone());
    let dir = tempfile::tempdir().unwrap();
    let settings = || TierConfig {
        directory: Some(dir.path().to_path_buf()),
        node_id: 1,
        peers: BTreeMap::new(),
        peer_token: None,
        shards: 1,
        state_bytes: 64 * 1024 * 1024,
        drain_batch_bytes: 6,
        drain_batch_records: 2,
        archive_id: Some(fixture.endpoint.clone()),
    };
    let tier = Tier::open(config.clone(), settings(), Some(archive.clone()))
        .await
        .unwrap();
    let key = "batch/log";
    let payloads: [&[u8]; 8] = [b"aa", b"bb", b"cc", b"dd", b"ee", b"ffffffg", b"gg", b"hh"];
    let mut expected = Vec::new();
    for (i, payload) in payloads.iter().enumerate() {
        let offset = expected
            .last()
            .map_or(0, |r: &append_core::Receipt| r.total_length);
        let receipt = tier
            .append(
                key,
                &i.to_string(),
                Bytes::copy_from_slice(payload),
                Some(offset),
            )
            .await
            .unwrap()
            .receipt;
        expected.push(receipt);
    }
    let pinned_manifest = tier.snapshot(key).await.unwrap();
    let old_tier = Arc::downgrade(&tier);
    drop(tier);
    // Reopen with the full backlog and no in-flight drain holding a prefix.
    eventually(async || old_tier.upgrade().is_none().then_some(())).await;

    fixture
        .state
        .fail_after_manifest_commit
        .store(true, Ordering::Relaxed);
    fixture
        .state
        .fail_resolution_after_commit
        .store(true, Ordering::Relaxed);
    fixture.state.offline.store(false, Ordering::Relaxed);
    let tier = eventually(async || {
        Tier::open(config.clone(), settings(), Some(archive.clone()))
            .await
            .ok()
    })
    .await;
    let pinned = tier
        .read_manifest(key, pinned_manifest, Some("bytes=1-5"))
        .unwrap();

    let database = dir.path().join("shard-0.sqlite");
    eventually(async || {
        let db = rusqlite::Connection::open(&database).ok()?;
        let count: u64 = db
            .query_row("SELECT count(*) FROM pending", [], |r| r.get(0))
            .ok()?;
        (count == 0).then_some(())
    })
    .await;

    // Two capped packs, one singleton before the oversized append, that
    // oversized singleton, and one final pack. Each uses one data and one
    // manifest PUT even though the first manifest response was lost.
    assert_eq!(fixture.state.generation.load(Ordering::Relaxed), 10);
    assert_eq!(fixture.state.objects.lock().await.len(), 6);
    assert_eq!(
        pinned
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        b"abbcc"
    );
    let actual = archive
        .read(key, None)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat();
    assert_eq!(actual, payloads.concat());
    for (receipt, payload) in expected.iter().zip(payloads) {
        let replay = archive
            .append(
                key,
                &receipt.request_id,
                Bytes::copy_from_slice(payload),
                Some(receipt.offset),
            )
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(&replay.receipt, receipt);
    }

    drop(tier);
    let restarted = eventually(async || {
        Tier::open(config.clone(), settings(), Some(archive.clone()))
            .await
            .ok()
    })
    .await;
    let snapshot = restarted.snapshot(key).await.unwrap();
    assert_eq!(snapshot.generation, 8);
    assert_eq!(
        restarted
            .read_manifest(key, snapshot, None)
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        actual,
    );

    // Read the old archive prefix before the final two records are published.
    // Later chunks of this same pinned stream need a refreshed archive lookup.
    fixture
        .state
        .reject_manifest_writes
        .store(true, Ordering::Relaxed);
    for (id, bytes) in [("9", b"ii"), ("10", b"jj")] {
        restarted
            .append(key, id, Bytes::from_static(bytes), None)
            .await
            .unwrap();
    }
    let mut stream = restarted
        .read_manifest(key, restarted.snapshot(key).await.unwrap(), None)
        .unwrap()
        .stream;
    assert_eq!(stream.try_next().await.unwrap().unwrap(), b"aa"[..]);
    fixture
        .state
        .reject_manifest_writes
        .store(false, Ordering::Relaxed);
    eventually(async || {
        let db = rusqlite::Connection::open(&database).ok()?;
        let count: u64 = db
            .query_row("SELECT count(*) FROM pending", [], |r| r.get(0))
            .ok()?;
        (count == 0).then_some(())
    })
    .await;
    assert_eq!(
        stream.try_collect::<Vec<_>>().await.unwrap().concat(),
        [&actual[2..], b"iijj"].concat()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rollover_survives_failed_snapshot_put_competing_cas_and_lost_reply() {
    use append_proxy::ProxyError;

    let fixture = Fixture::start().await;
    let state = &fixture.state;
    let config = Config {
        max_attempts: 1,
        ..Config::default()
    };
    let writer = fixture.service(config);
    let key = "shared/log";
    let payload = Bytes::from_static(b"x");
    for i in 0..64 {
        writer
            .append(key, &format!("id-{i}"), payload.clone(), Some(i))
            .await
            .unwrap();
    }
    let before = writer.snapshot(key).await.unwrap();
    state.reject_snapshot_writes.store(true, Ordering::Relaxed);
    assert!(matches!(
        writer.append(key, "next", payload.clone(), None).await,
        Err(ProxyError::Unavailable)
    ));
    assert_eq!(writer.snapshot(key).await.unwrap().etag, before.etag);
    state.reject_snapshot_writes.store(false, Ordering::Relaxed);

    // Both writers seal the identical prefix. The loser must verify that
    // immutable object, re-read the root and re-plan its blind append.
    let a = fixture.service(Config::default());
    let b = fixture.service(Config::default());
    *state.read_gate.lock().await = Some(Arc::new(Barrier::new(2)));
    state.gated_reads_remaining.store(2, Ordering::SeqCst);
    state
        .fail_after_manifest_commit
        .store(true, Ordering::Relaxed);
    let (first, second) = tokio::join!(
        a.append(key, "next", payload.clone(), None),
        b.append(key, "other", Bytes::from_static(b"y"), None),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_ne!(first.receipt.offset, second.receipt.offset);
    assert!(first.replayed || second.replayed);
    assert!(state.rejected_conditions.load(Ordering::Relaxed) >= 2);
    let cold = fixture.service(Config::default());
    assert_eq!(cold.snapshot(key).await.unwrap().manifest.generation, 66);
    let replay = cold
        .append(key, "id-0", payload.clone(), Some(0))
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.receipt.generation, 1);
    assert_eq!(replay.receipt.total_length, 1);
    let gets = state.snapshot_gets.load(Ordering::Relaxed);
    let tail = read(&cold, Some("bytes=-2")).await;
    assert_eq!(tail[(first.receipt.offset - 64) as usize], b'x');
    assert_eq!(tail[(second.receipt.offset - 64) as usize], b'y');
    assert_eq!(state.snapshot_gets.load(Ordering::Relaxed), gets);
    assert_eq!(
        read(&cold, Some("bytes=63-65")).await,
        [b"x".as_slice(), &tail].concat()
    );
    assert_eq!(state.snapshot_gets.load(Ordering::Relaxed), gets + 1);
    assert_eq!(
        cold.read_snapshot(before, None)
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        vec![b'x'; 64]
    );
}

// Use the real signed HTTP client and count metadata bodies on the receiving
// side. This intentionally excludes payload objects, headers and the final audit.
#[tokio::test]
#[ignore = "one-object 4096-append wire benchmark, run in release mode"]
async fn compare_manifest_transfer() {
    let mut totals = Vec::new();
    for flat in [true, false] {
        let fixture = Fixture::start().await;
        let service = fixture
            .service(Config::default())
            .as_ref()
            .clone()
            .with_flat_manifests(flat);
        let mut expected = Vec::new();
        let state = &fixture.state;
        for i in 0..4096u64 {
            let payload = Bytes::from(vec![i as u8; 64]);
            expected.extend_from_slice(&payload);
            let reply = service
                .append("shared/log", &format!("request-{i}"), payload, None)
                .await
                .unwrap();
            assert_eq!(reply.receipt.offset, i * 64);
            assert_eq!(reply.receipt.generation, i + 1);
            if [64, 512, 2048, 4096].contains(&(i + 1)) {
                let read_bytes = state.metadata_read.load(Ordering::Relaxed);
                let write_bytes = state.metadata_written.load(Ordering::Relaxed);
                let dirs = state.snapshot_gets.load(Ordering::Relaxed);
                let puts = state.snapshot_puts.load(Ordering::Relaxed);
                let calls = state.signed_requests.load(Ordering::Relaxed);
                println!(
                    "{}",
                    serde_json::json!({"flat": flat, "appends":i+1, "read_bytes":read_bytes, "write_bytes": write_bytes,"snapshot_gets": dirs,"snapshot_puts": puts,"all_requests":calls})
                );
                if i == 4095 {
                    totals.push(read_bytes + write_bytes);
                }
            }
        }
        let cold = fixture.service(Config::default());
        assert_eq!(read(&cold, None).await, expected);
        let first = cold
            .append("shared/log", "request-0", Bytes::from(vec![0; 64]), None)
            .await
            .unwrap();
        assert!(first.replayed);
        assert_eq!(first.receipt.generation, 1);
        assert_eq!(first.receipt.total_length, 64);
    }
    assert!(totals[1] * 10 < totals[0], "metadata bytes: {totals:?}");
}
