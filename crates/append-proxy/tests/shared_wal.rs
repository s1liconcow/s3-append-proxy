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
use object_store::{memory::InMemory, ObjectStore};
use std::{sync::Arc, time::Duration};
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
    let store = Arc::new(InMemory::new());
    let settings = Options {
        retain_records: 2,
        ..opts()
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
