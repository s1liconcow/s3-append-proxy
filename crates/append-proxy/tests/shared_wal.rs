use append_proxy::{
    tier::{Tier, TierConfig},
    wal::{Options, Wal},
    AppendService, Config, ProxyError,
};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use http_body_util::BodyExt;
use object_store::{
    memory::InMemory,
    path::Path,
    throttle::{ThrottleConfig, ThrottledStore},
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::timeout;
use tower::ServiceExt;

fn service(store: Arc<InMemory>) -> Arc<AppendService> {
    Arc::new(AppendService::new(store, Config::default()).unwrap())
}
fn opts() -> Options {
    Options {
        flush: Duration::ZERO,
        compact_after: 2,
        inline_bytes: 0,
        maintenance_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}
async fn read(wal: &Wal, key: &str, range: Option<&str>) -> Vec<u8> {
    wal.read(key, range)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat()
}
async fn count(store: &InMemory) -> usize {
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .filter(|m| m.location.as_ref().contains("/blocks/"))
        .count()
}
#[tokio::test]
async fn group_commit_indexes_and_replays_from_a_cold_process() {
    let store = Arc::new(InMemory::new());
    let settings = Options {
        flush: Duration::from_millis(20),
        ..opts()
    };
    let wal = Wal::open(service(store.clone()), settings.clone())
        .await
        .unwrap();
    let replies = futures::future::join_all((0..30).map(|i| {
        let wal = wal.clone();
        async move {
            wal.append(
                &format!("stream-{i}"),
                "same",
                Bytes::from(vec![i; 3]),
                Some(0),
            )
            .await
            .unwrap()
        }
    }))
    .await;
    assert_eq!(count(&store).await, 1);
    drop(wal);
    let reopened = Wal::open(service(store.clone()), settings).await.unwrap();
    for i in 0..30 {
        assert_eq!(read(&reopened, &format!("stream-{i}"), None).await, [i; 3]);
    }
    let replay = reopened
        .append("stream-4", "same", Bytes::from(vec![4; 3]), Some(0))
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.receipt, replies[4].receipt);
    assert!(matches!(
        reopened
            .append("stream-4", "same", Bytes::from(vec![4; 3]), None)
            .await,
        Err(ProxyError::Conflict(_))
    ));
    assert!(Wal::open(
        service(store),
        Options {
            shards: 2,
            ..opts()
        }
    )
    .await
    .is_err());
}

#[tokio::test]
async fn stale_publisher_cannot_overwrite_winner_or_collect_future_blocks() {
    let store = Arc::new(InMemory::new());
    let a = Wal::open(service(store.clone()), opts()).await.unwrap();
    let b = Wal::open(service(store.clone()), opts()).await.unwrap();
    let (x, y) = tokio::join!(
        a.append("k", "a", "abc".into(), Some(0)),
        b.append("k", "b", "xyz".into(), Some(0))
    );
    assert!(matches!(
        (&x, &y),
        (Ok(_), Err(ProxyError::Conflict(_))) | (Err(ProxyError::Conflict(_)), Ok(_))
    ));
    let expected = if x.is_ok() { b"abc" } else { b"xyz" };
    let path = store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.location.as_ref().contains("/blocks/"))
        .unwrap()
        .location;
    let future = object_store::path::Path::from(
        path.as_ref()
            .replace("00000000000000000001-", "00000000000000000002-"),
    );
    store
        .put(&future, Bytes::from_static(b"staged").into())
        .await
        .unwrap();
    a.maintain().await.unwrap();
    store.head(&future).await.unwrap();
    assert_eq!(read(&a, "k", None).await, expected);
    assert_eq!(read(&b, "k", None).await, expected);
    let (x, y) = tokio::join!(
        a.append("k", "c", "c".into(), None),
        b.append("k", "d", "d".into(), None)
    );
    assert_ne!(x.unwrap().receipt.offset, y.unwrap().receipt.offset);
    assert_eq!(read(&a, "k", None).await.len(), 5);
}

#[tokio::test]
async fn compact_while_streaming_then_sweep_and_recover() {
    let store = Arc::new(InMemory::new());
    let wal = Wal::open(service(store.clone()), opts()).await.unwrap();
    for (i, payload) in ["ab", "cde"].iter().enumerate() {
        wal.append(
            "k",
            &i.to_string(),
            Bytes::from_static(payload.as_bytes()),
            None,
        )
        .await
        .unwrap();
    }
    let snapshot = wal.read("k", None).await.unwrap();
    assert_eq!(wal.maintain().await.unwrap(), 0);
    assert_eq!(count(&store).await, 3);
    wal.append("k", "2", "f".into(), Some(5)).await.unwrap();
    assert_eq!(
        snapshot
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        b"abcde"
    );
    assert_eq!(wal.maintain().await.unwrap(), 2);
    assert_eq!(count(&store).await, 2);
    let fresh = Wal::open(service(store), opts()).await.unwrap();
    assert_eq!(read(&fresh, "k", Some("bytes=1-5")).await, b"bcdef");
    let old = fresh.append("k", "0", "ab".into(), None).await.unwrap();
    assert!(old.replayed);
    assert_eq!(old.receipt.total_length, 2);
}

#[tokio::test]
async fn retention_never_renumbers_or_reappends_expired_retries() {
    check_retention(opts()).await;
    // Every record exceeds this tail and commits inline before its copy.
    check_retention(Options {
        inline_bytes: 64,
        ..opts()
    })
    .await;
}

async fn check_retention(base: Options) {
    let store = Arc::new(InMemory::new());
    let settings = Options {
        retain_records: 2,
        ..base
    };
    let wal = Wal::open(service(store.clone()), settings.clone())
        .await
        .unwrap();
    assert!(wal.append("k", "blind", "a".into(), None).await.is_err());
    for i in 0..8u64 {
        assert_eq!(
            wal.append(
                "k",
                &i.to_string(),
                Bytes::from(vec![i as u8; 2]),
                Some(i * 2)
            )
            .await
            .unwrap()
            .receipt
            .generation,
            i + 1
        );
        wal.maintain().await.unwrap();
    }
    let fresh = Wal::open(service(store.clone()), settings).await.unwrap();
    assert!(matches!(
        fresh.read("k", Some("bytes=11-13")).await,
        Err(ProxyError::RangeNotSatisfiable(16))
    ));
    assert_eq!(read(&fresh, "k", None).await, [6, 6, 7, 7]);
    assert!(matches!(
        fresh.append("k", "0", vec![0, 0].into(), Some(0)).await,
        Err(ProxyError::Conflict(_))
    ));
    assert!(
        fresh
            .append("k", "6", vec![6, 6].into(), Some(12))
            .await
            .unwrap()
            .replayed
    );
    assert!(count(&store).await <= 2);
    assert!(Wal::open(service(store), opts()).await.is_err());
}

#[tokio::test]
async fn corrupt_payload_and_index_fail_closed() {
    let store = Arc::new(InMemory::new());
    let wal = Wal::open(service(store.clone()), opts()).await.unwrap();
    wal.append("k", "a", "abc".into(), None).await.unwrap();
    let path = store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.location.as_ref().contains("/blocks/"))
        .unwrap()
        .location;
    let mut bytes = store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    store
        .put(&path, Bytes::from(bytes.clone()).into())
        .await
        .unwrap();
    assert!(matches!(
        wal.read("k", Some("bytes=0-0"))
            .await
            .unwrap()
            .stream
            .next()
            .await,
        Some(Err(ProxyError::Corrupt))
    ));
    bytes[0] ^= 1;
    store.put(&path, Bytes::from(bytes).into()).await.unwrap();
    assert!(Wal::open(service(store), opts()).await.is_err());
}

#[tokio::test]
async fn ordered_sessions_atomic_batch_and_resumable_tail() {
    let wal = Wal::open(service(Arc::new(InMemory::new())), opts())
        .await
        .unwrap();
    let app = wal.clone().router(Some("token".into()), 1);
    let req = |path: &str| {
        Request::builder()
            .uri(path)
            .header("authorization", "Bearer token")
    };
    let denied = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/tail/k")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let frames = [
        r#"{"records":[{"id":"1","body":"a","offset":0}]}"#,
        r#"{"records":[{"id":"2","body":"b","offset":1},{"id":"3","body":"z","offset":7}]}"#,
        r#"{"records":[{"id":"2","body_b64":"Yw==","offset":1}]}"#,
    ]
    .join("\n");
    let parts = frames
        .as_bytes()
        .chunks(7)
        .map(|s| Ok::<_, std::io::Error>(Bytes::copy_from_slice(s)))
        .collect::<Vec<_>>();
    let res = app
        .clone()
        .oneshot(
            req("/v1/sessions/k")
                .method("POST")
                .body(Body::from_stream(futures::stream::iter(parts)))
                .unwrap(),
        )
        .await
        .unwrap();
    let out = res.into_body().collect().await.unwrap().to_bytes();
    let acks = std::str::from_utf8(&out)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(acks.len(), 3);
    assert_eq!(acks[0]["acks"][0]["receipt"]["offset"], 0);
    assert_eq!(acks[1]["status"], 409);
    assert_eq!(acks[2]["acks"][0]["receipt"]["offset"], 1);
    assert_eq!(read(&wal, "k", None).await, b"ac");
    let response = app
        .clone()
        .oneshot(
            req("/v1/tail/k?offset=0")
                .header("Last-Event-ID", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), "id: 2\ndata: Yw==\n\n");
    let next = timeout(Duration::from_secs(1), body.next());
    let writer = async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let res = app
            .oneshot(
                req("/v1/objects/k")
                    .method("POST")
                    .header("Idempotency-Key", "4")
                    .body(Body::from("d"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
    };
    let (event, _) = tokio::join!(next, writer);
    assert_eq!(event.unwrap().unwrap().unwrap(), "id: 3\ndata: ZA==\n\n");
}

#[tokio::test]
async fn ssd_leader_drains_distinct_keys_and_reads_back_after_eviction() {
    let store = Arc::new(InMemory::new());
    let archive = service(store.clone());
    let wal = Wal::open(
        archive.clone(),
        Options {
            flush: Duration::from_millis(10),
            ..opts()
        },
    )
    .await
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let tier = Tier::open_with_wal(
        Config::default(),
        TierConfig {
            directory: Some(directory.path().into()),
            node_id: 1,
            peers: Default::default(),
            peer_token: None,
            shards: 1,
            state_bytes: 64 << 20,
            drain_batch_bytes: 8 << 20,
            drain_batch_records: 64,
            archive_id: Some("test".into()),
        },
        Some(archive),
        Some(wal.clone()),
    )
    .await
    .unwrap();
    for key in ["one", "two", "three"] {
        tier.append(key, "a", key.to_owned().into(), Some(0))
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(4), async {
        while wal.read("three", None).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let reader = Wal::open(service(store), opts()).await.unwrap();
    for key in ["one", "two", "three"] {
        let manifest = tier.snapshot(key).await.unwrap();
        let bytes = tier
            .read_manifest(key, manifest, None)
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat();
        assert_eq!(bytes, key.as_bytes());
        assert_eq!(read(&reader, key, None).await, key.as_bytes());
    }
}

#[tokio::test]
async fn inline_tail_seals_while_an_old_reader_is_pinned() {
    let store = Arc::new(InMemory::new());
    let settings = Options {
        inline_bytes: 512,
        ..opts()
    };
    let wal = Wal::open(service(store.clone()), settings.clone())
        .await
        .unwrap();
    wal.append("log", "first", "abc".into(), Some(0))
        .await
        .unwrap();
    assert_eq!(count(&store).await, 0);
    let pinned = wal.read("log", None).await.unwrap();
    for n in 0..20u64 {
        wal.append(
            "log",
            &n.to_string(),
            Bytes::from(vec![n as u8; 10]),
            Some(3 + n * 10),
        )
        .await
        .unwrap();
    }
    assert!(count(&store).await > 1);
    assert_eq!(
        pinned
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        b"abc"
    );
    wal.maintain().await.unwrap();
    let other = Wal::open(service(store), settings).await.unwrap();
    let bytes = read(&other, "log", None).await;
    assert_eq!(bytes.len(), 203);
    assert_eq!(&bytes[193..], &[19; 10]);
    assert!(
        other
            .append("log", "first", "abc".into(), Some(0))
            .await
            .unwrap()
            .replayed
    );
}

#[tokio::test]
async fn long_log_exceeds_legacy_cap_and_keeps_exact_receipts() {
    let store = Arc::new(InMemory::new());
    let wal = Wal::open(service(store.clone()), opts()).await.unwrap();
    let app = wal.clone().router(None, 16);
    for i in 0..5u64 {
        let records = (i * 1000..(i + 1) * 1000)
            .map(|j| serde_json::json!({"body":"a","id":j.to_string(),"offset":j}))
            .collect::<Vec<_>>();
        let req = Request::post("/v1/batches/big")
            .body(Body::from(
                serde_json::json!({"records":records}).to_string(),
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::OK
        );
    }
    wal.maintain().await.unwrap();
    let reader = Wal::open(service(store), opts()).await.unwrap();
    let reply = reader
        .append("big", "0", "a".into(), Some(0))
        .await
        .unwrap();
    assert!(reply.replayed);
    assert_eq!(reply.receipt.total_length, 1);
    assert_eq!(read(&reader, "big", None).await, vec![b'a'; 5000]);
}

#[tokio::test]
async fn background_compaction_runs_without_admin_calls_and_respects_limits() {
    let store = Arc::new(InMemory::new());
    let settings = Options {
        maintenance_interval: Duration::from_millis(50),
        ..opts()
    };
    let wal = Wal::open(service(store.clone()), settings.clone())
        .await
        .unwrap();
    for i in 0..2 {
        wal.append("k", &i.to_string(), "abcd".into(), None)
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(2), async {
        while count(&store).await != 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let fresh = Wal::open(service(store), settings).await.unwrap();
    assert_eq!(read(&fresh, "k", Some("bytes=2-5")).await, b"cdab");
}

#[tokio::test]
async fn duplex_session_acks_while_request_is_still_open() {
    let wal = Wal::open(service(Arc::new(InMemory::new())), Options::default())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = wal.clone().router(None, 2);
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder()
        .no_proxy()
        .http2_prior_knowledge()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(4);
    let upstream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|frame| (Ok::<_, std::io::Error>(frame), rx))
    });
    let frame = |i: u64| {
        Bytes::from(format!(
            "{}\n",
            serde_json::json!({"records":[{"body":"x","id":i.to_string(),"offset":i}]})
        ))
    };
    tx.send(frame(0)).await.unwrap();
    tx.send(frame(1)).await.unwrap();
    let response = client
        .post(format!("http://{address}/v1/sessions/k"))
        .body(reqwest::Body::wrap_stream(upstream))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let mut buf = Vec::new();
    while buf.iter().filter(|&&b| b == b'\n').count() < 2 {
        buf.extend_from_slice(&stream.next().await.unwrap().unwrap());
    }
    assert_eq!(read(&wal, "k", None).await, b"xx");
    tx.send(frame(2)).await.unwrap();
    drop(tx);
    while let Some(data) = stream.next().await {
        buf.extend_from_slice(&data.unwrap());
    }
    let lines = std::str::from_utf8(&buf)
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 3);
    for (i, line) in lines.iter().enumerate() {
        let reply: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(reply["sequence"], i);
        assert_eq!(reply["acks"][0]["receipt"]["offset"], i);
    }
    server.abort();
}

/// Rejects immutable block writes on demand and counts root downloads.
#[derive(Debug, Default)]
struct FaultyStore {
    inner: Arc<InMemory>,
    reject_blocks: AtomicBool,
    root_downloads: AtomicUsize,
}
impl std::fmt::Display for FaultyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FaultyStore")
    }
}
#[async_trait::async_trait]
impl ObjectStore for FaultyStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if path.as_ref().contains("/blocks/") && self.reject_blocks.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "FaultyStore",
                source: "rejected block".into(),
            });
        }
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let result = self.inner.get_opts(path, options).await?;
        if path.as_ref().ends_with("/head") {
            self.root_downloads.fetch_add(1, Ordering::SeqCst);
        }
        Ok(result)
    }
    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.inner.delete(path).await
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn large_groups() -> Options {
    Options {
        inline_bytes: 512,
        commit_bytes: 4096,
        compact_after: 64,
        ..opts()
    }
}
async fn root_bytes(store: &InMemory) -> u64 {
    let objects = store.list(None).try_collect::<Vec<_>>().await.unwrap();
    let root = objects
        .iter()
        .find(|m| m.location.as_ref().ends_with("/head"));
    root.unwrap().size
}

#[tokio::test]
async fn acknowledged_groups_do_not_depend_on_their_block_copies() {
    let inner = Arc::new(InMemory::new());
    let store = Arc::new(FaultyStore {
        inner: inner.clone(),
        ..Default::default()
    });
    let faulty = Arc::new(AppendService::new(store.clone(), Config::default()).unwrap());
    let wal = Wal::open(faulty, large_groups()).await.unwrap();
    let follower = Wal::open(service(inner.clone()), large_groups())
        .await
        .unwrap();
    let body = |i: u8| Bytes::from(vec![i; 1000]);
    let mut expected = Vec::new();

    // With every copy failing, the root alone must carry what was acknowledged.
    store.reject_blocks.store(true, Ordering::SeqCst);
    for i in 0..3u8 {
        wal.append("k", &i.to_string(), body(i), Some(i as u64 * 1000))
            .await
            .unwrap();
        expected.extend_from_slice(&body(i));
        assert_eq!(read(&follower, "k", None).await, expected);
    }
    assert_eq!(count(&inner).await, 0);
    let crashed = Wal::open(service(inner.clone()), large_groups())
        .await
        .unwrap();
    assert_eq!(read(&crashed, "k", None).await, expected);

    // A full root applies backpressure instead of acknowledging or growing.
    assert!(wal.append("k", "3", body(3), Some(3000)).await.is_err());
    assert!(root_bytes(&inner).await < 5000);
    assert_eq!(read(&follower, "k", None).await, expected);

    store.reject_blocks.store(false, Ordering::SeqCst);
    let reply = wal.append("k", "3", body(3), Some(3000)).await.unwrap();
    assert!(!reply.replayed);
    assert_eq!(reply.receipt.generation, 4);
    expected.extend_from_slice(&body(3));
    assert_eq!(read(&follower, "k", None).await, expected);

    // Two quiet passes release the payloads. The sweep keeps their copies.
    wal.maintain().await.unwrap();
    wal.maintain().await.unwrap();
    assert!(root_bytes(&inner).await < 1500);
    assert_eq!(count(&inner).await, 4);
    let cold = Wal::open(service(inner.clone()), large_groups())
        .await
        .unwrap();
    for reader in [&wal, &follower, &cold] {
        assert_eq!(read(reader, "k", None).await, expected);
    }
    let replay = cold.append("k", "0", body(0), Some(0)).await.unwrap();
    assert!(replay.replayed);

    let downloads = store.root_downloads.load(Ordering::SeqCst);
    read(&wal, "k", None).await;
    read(&wal, "k", None).await;
    assert_eq!(store.root_downloads.load(Ordering::SeqCst), downloads);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_writers_keep_large_groups_through_maintenance() {
    let store = Arc::new(InMemory::new());
    let settings = Options {
        compact_after: 4,
        ..large_groups()
    };
    let mut writers = Vec::new();
    for _ in 0..2 {
        writers.push(
            Wal::open(service(store.clone()), settings.clone())
                .await
                .unwrap(),
        );
    }
    // Sizes cross the tail limit and the commit limit in both directions.
    let body = |w: usize, i: usize| Bytes::from(vec![(w * 40 + i) as u8; [40, 900, 5000][i % 3]]);
    let tasks = writers.iter().cloned().enumerate().map(|(w, wal)| {
        tokio::spawn(async move {
            let key = format!("writer-{w}");
            let mut offset = 0;
            for i in 0..40 {
                let data = body(w, i);
                // A lost race can exhaust one call's attempts. Retry it as a client would.
                let reply = loop {
                    match wal
                        .append(&key, &i.to_string(), data.clone(), Some(offset))
                        .await
                    {
                        Ok(reply) => break reply,
                        Err(ProxyError::Unavailable | ProxyError::Backend) => {}
                        Err(error) => panic!("{error}"),
                    }
                };
                assert_eq!(reply.receipt.generation, i as u64 + 1);
                offset += data.len() as u64;
                if i % 5 == 0 {
                    let _ = wal.maintain().await;
                }
            }
        })
    });
    timeout(
        Duration::from_secs(60),
        futures::future::try_join_all(tasks),
    )
    .await
    .unwrap()
    .unwrap();
    for _ in 0..3 {
        writers[0].maintain().await.unwrap();
    }
    let cold = Wal::open(service(store), settings).await.unwrap();
    for w in 0..2 {
        let expected = (0..40).flat_map(|i| body(w, i)).collect::<Vec<_>>();
        for reader in [&cold, &writers[0], &writers[1]] {
            assert_eq!(read(reader, &format!("writer-{w}"), None).await, expected);
        }
    }
}

/// Requests that take as long as in a remote bucket. There, readers overlap with commits,
/// maintenance and each other in every way.
fn slow(store: Arc<dyn ObjectStore>) -> Arc<AppendService> {
    let config = ThrottleConfig {
        wait_get_per_call: Duration::from_millis(4),
        wait_put_per_call: Duration::from_millis(9),
        ..ThrottleConfig::default()
    };
    let store = ThrottledStore::new(store, config);
    Arc::new(AppendService::new(Arc::new(store), Config::default()).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_beside_commits_have_everything_acknowledged_before() {
    for (inline_bytes, commit_bytes) in [(0, 0), (300, 600)] {
        let store = Arc::new(InMemory::new());
        let options = Options {
            inline_bytes,
            commit_bytes,
            compact_after: 4,
            flush: Duration::ZERO,
            ..opts()
        };
        let mut wals = Vec::new();
        for _ in 0..2 {
            let wal = Wal::open(slow(store.clone()), options.clone()).await;
            wals.push(wal.unwrap());
        }
        let acked = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        for w in 0..6 {
            let (wal, acked) = (wals[w % 2].clone(), acked.clone());
            writers.push(tokio::spawn(async move {
                for i in 0..25 {
                    // Each record tells where it ends.
                    let record = Bytes::from(format!("{w}:{i:<96}\n"));
                    let id = format!("{w}-{i}");
                    let reply = loop {
                        match wal.append("k", &id, record.clone(), None).await {
                            Ok(reply) => break reply,
                            Err(ProxyError::Unavailable) => {}
                            Err(error) => panic!("{error}"),
                        }
                    };
                    let end = reply.receipt.offset + reply.receipt.length;
                    acked.fetch_max(end as usize, Ordering::SeqCst);
                }
            }));
        }
        let mut others = Vec::new();
        for r in 0..8 {
            let (wal, acked, done) = (wals[r % 2].clone(), acked.clone(), done.clone());
            others.push(tokio::spawn(async move {
                let mut last: Vec<u8> = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let before = acked.load(Ordering::SeqCst);
                    if before == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        continue;
                    }
                    let now = read(&wal, "k", None).await;
                    assert!(now.len() >= before && now.starts_with(&last));
                    let part = read(&wal, "k", Some(&format!("bytes={}-", before - 50))).await;
                    let common = part.len().min(now.len() - (before - 50));
                    assert_eq!(part[..common], now[before - 50..][..common]);
                    last = now;
                }
            }));
        }
        for wal in wals.clone() {
            let done = done.clone();
            others.push(tokio::spawn(async move {
                while !done.load(Ordering::SeqCst) {
                    // It can lose against a commit of the other process.
                    let _ = wal.maintain().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }));
        }
        for writer in writers {
            writer.await.unwrap();
        }
        done.store(true, Ordering::SeqCst);
        for other in others {
            other.await.unwrap();
        }
        let all = String::from_utf8(read(&wals[0], "k", None).await).unwrap();
        assert_eq!(all.len(), 6 * 25 * 99);
        for w in 0..6 {
            let own = all.lines().filter(|l| l.starts_with(&format!("{w}:")));
            let order: Vec<usize> = own.map(|l| l[2..].trim().parse().unwrap()).collect();
            assert_eq!(order, (0..25).collect::<Vec<_>>());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn readers_share_checks_and_do_not_wait_for_commits() {
    let config = ThrottleConfig {
        wait_get_per_call: Duration::from_millis(80),
        wait_put_per_call: Duration::from_millis(260),
        ..ThrottleConfig::default()
    };
    let store = Arc::new(ThrottledStore::new(InMemory::new(), config));
    let service = AppendService::new(store, Config::default()).unwrap();
    let wal = Wal::open(Arc::new(service), opts()).await.unwrap();
    for i in 0..3 {
        let payload = Bytes::from(vec![i; 100]);
        wal.append("k", &i.to_string(), payload, None)
            .await
            .unwrap();
    }
    let started = tokio::time::Instant::now();
    let commit = wal.append("k", "last", "x".into(), None);
    let reads = futures::future::join_all((0..40).map(|_| async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(read(&wal, "k", Some("bytes=0-99")).await == [0; 100]);
        started.elapsed()
    }));
    let (reply, times) = tokio::join!(commit, reads);
    reply.unwrap();
    // One after the other would take 40 times 160 ms, after the commit of 520 ms.
    assert!(
        times.iter().max().unwrap() < &Duration::from_millis(400),
        "{times:?}"
    );
}
