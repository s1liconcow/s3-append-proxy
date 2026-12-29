use append_proxy::{
    router,
    tier::{Tier, TierConfig},
    AppendService, Config, ProxyError,
};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use bytes::Bytes;
use futures::TryStreamExt;
use http_body_util::BodyExt;
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
    ObjectStore,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tower::ServiceExt;

fn service(store: Arc<dyn ObjectStore>) -> Arc<AppendService> {
    Arc::new(AppendService::new(store, Config::default()).unwrap())
}
async fn contents(service: &AppendService, key: &str, range: Option<&str>) -> Vec<u8> {
    service
        .read(key, range)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect()
}
#[tokio::test]
async fn retry_binds_payload_offset_and_returns_original_receipt() {
    let service = service(Arc::new(InMemory::new()));
    let first = service
        .append("log", "a", Bytes::from_static(b"hello"), Some(0))
        .await
        .unwrap();
    service
        .append("log", "b", Bytes::from_static(b"world"), None)
        .await
        .unwrap();
    let repeated = service
        .append("log", "a", Bytes::from_static(b"hello"), Some(0))
        .await
        .unwrap();
    assert_eq!(first.receipt, repeated.receipt);
    assert!(repeated.replayed);
    assert!(matches!(
        service
            .append("log", "a", Bytes::from_static(b"other"), Some(0))
            .await,
        Err(ProxyError::Conflict(_))
    ));
    assert!(matches!(
        service
            .append("log", "a", Bytes::from_static(b"hello"), None)
            .await,
        Err(ProxyError::Conflict(_))
    ));
    assert!(matches!(
        service
            .append("log", "c", Bytes::from_static(b"!"), Some(0))
            .await,
        Err(ProxyError::Conflict(_))
    ));
    assert_eq!(contents(&service, "log", None).await, b"helloworld");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_instances_preserve_concurrent_appends_and_offsets() {
    let store = Arc::new(InMemory::new());
    let a = service(store.clone());
    let b = service(store);
    let mut workers = tokio::task::JoinSet::new();
    for index in 0..32u32 {
        let service = if index % 2 == 0 { a.clone() } else { b.clone() };
        workers.spawn(async move {
            let reply = service
                .append(
                    "shared",
                    &format!("r-{index}"),
                    Bytes::copy_from_slice(&index.to_be_bytes()),
                    None,
                )
                .await
                .unwrap();
            (index, reply.receipt.offset)
        });
    }
    let mut receipts = Vec::new();
    while let Some(result) = workers.join_next().await {
        receipts.push(result.unwrap());
    }
    let bytes = contents(&a, "shared", None).await;
    assert_eq!(bytes.len(), 128);
    for (index, offset) in receipts {
        assert_eq!(
            &bytes[offset as usize..offset as usize + 4],
            &index.to_be_bytes()
        );
    }
}
#[tokio::test]
async fn pinned_reads_and_cross_segment_ranges_are_exact() {
    let service = service(Arc::new(InMemory::new()));
    service
        .append("log", "a", Bytes::from_static(b"abc"), None)
        .await
        .unwrap();
    let pinned = service.snapshot("log").await.unwrap();
    service
        .append("log", "b", Bytes::from_static(b"defgh"), None)
        .await
        .unwrap();
    let old = service
        .read_snapshot(pinned, None)
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(old.concat(), b"abc");
    assert_eq!(contents(&service, "log", Some("bytes=2-5")).await, b"cdef");
    assert_eq!(contents(&service, "log", Some("bytes=-3")).await, b"fgh");
    assert_eq!(contents(&service, "log", Some("bytes=6-")).await, b"gh");
    assert!(matches!(
        service.read("log", Some("bytes=8-")).await,
        Err(ProxyError::RangeNotSatisfiable(8))
    ));
}
#[tokio::test]
async fn http_contract_auth_limits_head_and_ranges() {
    let service = service(Arc::new(InMemory::new()));
    let app = router(service, Some("test-token".into()), 2);
    let denied = app
        .clone()
        .oneshot(
            Request::post("/v1/objects/log")
                .header("idempotency-key", "a")
                .body(Body::from("abc"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let make = |method: &str| {
        Request::builder()
            .method(method)
            .uri("/v1/objects/log")
            .header("authorization", "Bearer test-token")
    };
    let created = app
        .clone()
        .oneshot(
            make("POST")
                .header("idempotency-key", "a")
                .body(Body::from("abcdef"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let replay = app
        .clone()
        .oneshot(
            make("POST")
                .header("idempotency-key", "a")
                .body(Body::from("abcdef"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let head = app
        .clone()
        .oneshot(
            make("HEAD")
                .header("range", "bytes=0-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.headers()["content-length"], "6");
    assert_eq!(head.status(), StatusCode::OK);
    assert!(head
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());
    let get = app
        .clone()
        .oneshot(
            make("GET")
                .header("range", "bytes=1-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(get.headers()["content-range"], "bytes 1-3/6");
    assert_eq!(
        get.into_body().collect().await.unwrap().to_bytes(),
        Bytes::from_static(b"bcd")
    );
    let invalid = app
        .oneshot(
            make("GET")
                .header("range", "bytes=99-")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(invalid.headers()["content-range"], "bytes */6");
}
#[tokio::test]
async fn manifest_and_payload_limits_are_explicit() {
    let service = Arc::new(
        AppendService::new(
            Arc::new(InMemory::new()),
            Config {
                max_append_bytes: 3,
                max_entries: 1,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    assert!(matches!(
        service
            .append("log", "big", Bytes::from_static(b"abcd"), None)
            .await,
        Err(ProxyError::TooLarge)
    ));
    service
        .append("log", "a", Bytes::from_static(b"abc"), None)
        .await
        .unwrap();
    assert!(matches!(
        service
            .append("log", "b", Bytes::from_static(b"a"), None)
            .await,
        Err(ProxyError::Full)
    ));
    assert!(
        service
            .append("log", "a", Bytes::from_static(b"abc"), None)
            .await
            .unwrap()
            .replayed
    );
    assert!(matches!(
        service
            .append("", "a", Bytes::from_static(b"a"), None)
            .await,
        Err(ProxyError::Invalid(_))
    ));
    assert!(matches!(
        service.append("log", "empty", Bytes::new(), None).await,
        Err(ProxyError::Invalid(_))
    ));
    let app = router(service, None, 1);
    let response = app
        .oneshot(
            Request::post("/v1/objects/log")
                .header("idempotency-key", "large")
                .body(Body::from("abcd"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
#[tokio::test]
async fn corrupt_segment_is_detected_before_stream_delivery() {
    let store = Arc::new(InMemory::new());
    let service = service(store.clone());
    service
        .append("log", "a", Bytes::from_static(b"hello"), None)
        .await
        .unwrap();
    let snapshot = service.snapshot("log").await.unwrap();
    let location = object_store::path::Path::from(format!(
        "verify-local-append/{}",
        snapshot.manifest.entries[0].segment
    ));
    store
        .put(&location, Bytes::from_static(b"wrong").into())
        .await
        .unwrap();
    let result = service
        .read("log", None)
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await;
    assert!(matches!(result, Err(ProxyError::Corrupt)));
}

#[tokio::test]
async fn stalled_upload_times_out_and_saturation_sheds_load() {
    let service = Arc::new(
        AppendService::new(
            Arc::new(InMemory::new()),
            Config {
                io_timeout: std::time::Duration::from_millis(100),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let app = router(service, None, 1);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let stalled = Body::from_stream(futures::stream::once(async move {
        let _ = started_tx.send(());
        futures::future::pending::<Result<Bytes, std::io::Error>>().await
    }));
    let request = Request::post("/v1/objects/log")
        .header("idempotency-key", "stalled")
        .body(stalled)
        .unwrap();
    let pending = tokio::spawn(app.clone().oneshot(request));
    started_rx.await.unwrap();
    let overloaded = app
        .clone()
        .oneshot(Request::get("/v1/objects/log").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(overloaded.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(overloaded.headers()["retry-after"], "1");
    let timed_out = tokio::time::timeout(std::time::Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(timed_out.status(), StatusCode::REQUEST_TIMEOUT);
    let recovered = app
        .oneshot(Request::get("/v1/objects/log").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(recovered.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn offline_collection_preserves_shared_packs_and_fences_retired_keys() {
    use append_core::{digest_hex, manifest_key, PACKED_SEGMENT_PREFIX};
    use object_store::path::Path;

    let store = Arc::new(InMemory::new());
    let config = Config::default();
    let prefix = config.prefix.clone();
    let service = Arc::new(AppendService::new(store.clone(), config).unwrap());
    let app = append_proxy::router_with_retirement(service.clone(), None, 4, true);
    let path = |name: &str| Path::from(format!("{prefix}/{name}"));
    let pack = format!("{PACKED_SEGMENT_PREFIX}{}", digest_hex(b"xy"));
    store
        .put(&path(&pack), Bytes::from_static(b"xy").into())
        .await
        .unwrap();
    for (offset, (key, byte)) in [("a", b"x"), ("b", b"y")].into_iter().enumerate() {
        service
            .append(key, "record", Bytes::from_static(byte), None)
            .await
            .unwrap();
        let mut manifest = service.snapshot(key).await.unwrap().manifest;
        manifest.entries[0].segment = format!("{pack}/{offset}");
        store
            .put(
                &path(&manifest_key(key)),
                serde_json::to_vec(&manifest).unwrap().into(),
            )
            .await
            .unwrap();
    }
    let other = path("segments/operator-file");
    store
        .put(&other, Bytes::from_static(b"keep").into())
        .await
        .unwrap();
    let tag = service.snapshot("a").await.unwrap().etag;
    let delete = |key: &str, header, value: &str| {
        Request::delete(format!("/v1/objects/{key}"))
            .header(header, value)
            .body(Body::empty())
            .unwrap()
    };
    let response = app
        .clone()
        .oneshot(delete("a", "if-match", &format!("\"{}\"", "f".repeat(64))))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(
        app.clone()
            .oneshot(delete("a", "if-match", &tag))
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone()
            .oneshot(delete("absent", "if-none-match", "*"))
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    for key in ["a", "absent"] {
        assert!(matches!(
            service
                .append(key, "late", Bytes::from_static(b"late"), Some(0))
                .await,
            Err(ProxyError::Retired)
        ));
    }
    let preview = service.collect_offline(false).await.unwrap();
    assert_eq!(
        (
            preview.orphan_segments,
            preview.orphan_bytes,
            preview.deleted_segments
        ),
        (2, 2, 0)
    );
    let corrupt = path(&manifest_key("corrupt"));
    store
        .put(&corrupt, Bytes::from_static(b"invalid").into())
        .await
        .unwrap();
    assert!(service.collect_offline(true).await.is_err());
    store.delete(&corrupt).await.unwrap();
    let applied = service.collect_offline(true).await.unwrap();
    assert_eq!((applied.retired_objects, applied.deleted_segments), (2, 2));
    assert_eq!(contents(&service, "b", None).await, b"y");
    assert!(store.head(&other).await.is_ok());
    assert_eq!(
        service
            .collect_offline(true)
            .await
            .unwrap()
            .deleted_segments,
        0
    );
}

/// Small appends run on the connection's thread while the shard is free, and
/// the rest on the shard's own thread. Clients must not notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_shards_order_concurrent_appends_of_any_size() {
    let disk = tempfile::tempdir().unwrap();
    for directory in [None, Some(disk.path().to_owned())] {
        let settings = TierConfig {
            directory,
            node_id: 1,
            peers: Default::default(),
            peer_token: None,
            shards: 2,
            state_bytes: 64 * 1024 * 1024,
            drain_batch_bytes: 0,
            drain_batch_records: 64,
            archive_id: None,
        };
        let tier = Tier::open(Config::default(), settings, None).await.unwrap();
        let writers = (0..8u8).map(|writer| {
            let tier = tier.clone();
            tokio::spawn(async move {
                let mut receipts = Vec::new();
                for step in 0..30usize {
                    let id = format!("{writer}-{step}");
                    let size = [1, 5000, 100_000][(usize::from(writer) + step) % 3];
                    let payload = Bytes::from(vec![writer; size]);
                    let reply = tier.append("shared", &id, payload.clone(), None);
                    let first = reply.await.unwrap();
                    let again = tier.append("shared", &id, payload, None).await.unwrap();
                    assert!(!first.replayed && again.replayed);
                    assert_eq!(first.receipt, again.receipt);
                    let own = format!("own-{writer}");
                    let own = tier.append(&own, &id, Bytes::from_static(b"x"), Some(step as u64));
                    assert_eq!(own.await.unwrap().receipt.total_length, step as u64 + 1);
                    // A read begun after the acknowledgment includes the append.
                    let manifest = tier.snapshot("shared").await.unwrap();
                    assert!(manifest.length >= first.receipt.total_length);
                    receipts.push((first.receipt, writer));
                }
                receipts
            })
        });
        let mut receipts = Vec::new();
        for writer in futures::future::join_all(writers).await {
            receipts.extend(writer.unwrap());
        }
        receipts.sort_by_key(|(receipt, _)| receipt.offset);
        let mut expected = Vec::new();
        for ((receipt, writer), generation) in receipts.iter().zip(1..) {
            assert_eq!(receipt.offset, expected.len() as u64);
            assert_eq!(receipt.generation, generation);
            expected.resize(expected.len() + receipt.length as usize, *writer);
        }
        let manifest = tier.snapshot("shared").await.unwrap();
        let read = tier.read_manifest("shared", manifest, None).unwrap();
        let read = read.stream.try_collect::<Vec<_>>().await.unwrap().concat();
        assert!(read == expected);
    }
}
/// Raft bounds the size of a round by the append limit. Appends that wait
/// together for the disk may exceed it, and must all succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_append_limit_does_not_refuse_concurrent_appends() {
    let disk = tempfile::tempdir().unwrap();
    let settings = TierConfig {
        directory: Some(disk.path().to_owned()),
        node_id: 1,
        peers: Default::default(),
        peer_token: None,
        shards: 1,
        state_bytes: 64 * 1024 * 1024,
        drain_batch_bytes: 0,
        drain_batch_records: 64,
        archive_id: None,
    };
    let config = Config {
        max_append_bytes: 16 * 1024,
        ..Config::default()
    };
    let tier = Tier::open(config, settings, None).await.unwrap();
    let appends = (0..100).map(|id| {
        let tier = tier.clone();
        tokio::spawn(async move {
            let payload = Bytes::from(vec![1; 16 * 1024]);
            tier.append(&format!("log-{}", id % 8), &id.to_string(), payload, None)
                .await
        })
    });
    for reply in futures::future::join_all(appends).await {
        assert!(!reply.unwrap().unwrap().replayed);
    }
}

#[tokio::test]
async fn a_client_can_decline_the_validator() {
    let app = router(service(Arc::new(InMemory::new())), None, 4);
    let send = |method: &str, headers: &[(&str, &str)]| {
        let mut request = Request::builder().method(method).uri("/v1/objects/log");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let app = app.clone();
        async move { app.oneshot(request.body(Body::from("body")).unwrap()).await }
    };
    let created = send("POST", &[("idempotency-key", "1")]).await.unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    for method in ["HEAD", "GET"] {
        let full = send(method, &[]).await.unwrap();
        let tag = full.headers()["etag"].to_str().unwrap();
        let minimal = ("prefer", "return=minimal");
        let short = send(method, &[minimal]).await.unwrap();
        assert_eq!(short.status(), StatusCode::OK);
        assert!(!short.headers().contains_key("etag"));
        assert_eq!(short.headers()["content-length"], "4");
        // A condition needs it.
        let same = send(method, &[minimal, ("if-none-match", tag)]).await;
        assert_eq!(same.unwrap().status(), StatusCode::NOT_MODIFIED);
        let other = send(method, &[minimal, ("if-none-match", "\"x\"")]).await;
        assert_eq!(other.unwrap().headers()["etag"], tag);
    }
}

/// A store where every request takes as long as in a remote bucket.
fn slow(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    let config = ThrottleConfig {
        wait_get_per_call: Duration::from_millis(20),
        wait_put_per_call: Duration::from_millis(40),
        ..ThrottleConfig::default()
    };
    Arc::new(ThrottledStore::new(store, config))
}

#[tokio::test]
async fn overlapping_appends_share_commits_and_stay_exact() {
    let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Two processes, which cannot share with each other.
    let services = [service(slow(memory.clone())), service(slow(memory.clone()))];
    let started = Instant::now();
    let tasks = (0..200).map(|i: usize| {
        let service = services[i % 2].clone();
        tokio::spawn(async move {
            let payload = Bytes::from(format!("{i:04}"));
            // Some come twice at once, as after a lost connection.
            let id = format!("r{i}");
            let append = || service.append("log", &id, payload.clone(), None);
            let (a, b) = tokio::join!(append(), async {
                match i % 5 {
                    0 => Some(append().await.unwrap()),
                    _ => None,
                }
            });
            let a = a.unwrap();
            if let Some(b) = b {
                assert_eq!(a.receipt, b.receipt);
                assert!(a.replayed != b.replayed);
            }
            (a.receipt.offset, format!("{i:04}"))
        })
    });
    let mut receipts = Vec::new();
    for task in tasks.collect::<Vec<_>>() {
        receipts.push(task.await.unwrap());
    }
    // One commit for each would take 200 times 60 ms.
    assert!(started.elapsed() < Duration::from_secs(3));
    receipts.sort();
    let expected: String = receipts.iter().map(|(_, text)| text.as_str()).collect();
    assert!(receipts
        .iter()
        .zip(0..)
        .all(|((start, _), i)| *start == i * 4));
    let fresh = service(memory);
    assert_eq!(contents(&fresh, "log", None).await, expected.as_bytes());
}

#[tokio::test]
async fn overlapping_appends_with_offsets_form_a_chain() {
    let service = service(slow(Arc::new(InMemory::new())));
    let append = |id: String, offset: u64| {
        let service = service.clone();
        async move {
            let payload = Bytes::from_static(b"ab");
            service.append("log", &id, payload, Some(offset)).await
        }
    };
    // Three for each offset. The later offsets are only right once the earlier are stored.
    let tasks = (0..30u64).map(|i| append(format!("r{i}"), i / 3 * 2));
    let results = futures::future::join_all(tasks).await;
    let mut starts = Vec::new();
    for result in results {
        match result {
            Ok(reply) => starts.push(reply.receipt.offset),
            Err(error) => assert!(matches!(error, ProxyError::Conflict(_)), "{error}"),
        }
    }
    let length = service.read("log", None).await.unwrap().full_length;
    starts.sort();
    assert!(!starts.is_empty());
    assert_eq!(starts, (0..length).step_by(2).collect::<Vec<_>>());
    // Every conflict was a decision about a stored state, so the chain can go on.
    let reply = append("next".into(), length).await.unwrap();
    assert_eq!(reply.receipt.offset, length);
}

#[tokio::test]
async fn a_failing_append_does_not_harm_those_beside_it() {
    let config = Config {
        max_entries: 40,
        ..Config::default()
    };
    let store = slow(Arc::new(InMemory::new()));
    let service = Arc::new(AppendService::new(store, config).unwrap());
    let tasks = (0..60).map(|i| {
        let service = service.clone();
        async move {
            let payload = Bytes::from_static(b"x");
            service.append("log", &format!("r{i}"), payload, None).await
        }
    });
    // Those that are cut off must not hold up the others.
    let cut = tokio::time::timeout(
        Duration::from_millis(70),
        futures::future::join_all((0..5).map(|i| {
            let service = service.clone();
            async move {
                let payload = Bytes::from_static(b"y");
                service.append("log", &format!("c{i}"), payload, None).await
            }
        })),
    );
    let (results, _) = tokio::join!(futures::future::join_all(tasks), cut);
    let stored = results.iter().filter(|result| result.is_ok()).count();
    let full = |error: &ProxyError| matches!(error, ProxyError::Full);
    assert!(results.iter().all(|r| r.as_ref().err().is_none_or(full)));
    let length = service.read("log", None).await.unwrap().full_length as usize;
    assert!(
        (35..=40).contains(&stored) && length == 40,
        "{stored} {length}"
    );
}

#[tokio::test]
async fn a_read_of_a_known_object_sees_what_others_stored_since() {
    let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (reader, writer) = (service(slow(memory.clone())), service(memory));
    let mut expected = Vec::new();
    for i in 0..12u8 {
        let payload = Bytes::from(vec![b'a' + i; 100]);
        expected.extend_from_slice(&payload);
        writer
            .append("log", &format!("r{i}"), payload, None)
            .await
            .unwrap();
        // The reader knows an older root each time, and guesses with it.
        for (range, from) in [
            ("bytes=50-", 50),
            ("bytes=-120", expected.len().max(120) - 120),
        ] {
            let read = contents(&reader, "log", Some(range)).await;
            assert_eq!(read, expected[from..]);
        }
        let started = Instant::now();
        assert_eq!(
            contents(&reader, "log", Some("bytes=0-99")).await,
            [b'a'; 100]
        );
        // The segment came with the root.
        assert!(started.elapsed() < Duration::from_millis(39));
    }
}

#[tokio::test]
async fn the_writer_that_wins_learns_who_was_refused() {
    let app = router(service(Arc::new(InMemory::new())), None, 16);
    let append = |id: &'static str, offset: u64, party: Option<&'static str>| {
        let mut request = Request::post("/v1/objects/log")
            .header("append-offset", offset)
            .header("idempotency-key", id);
        if let Some(party) = party {
            request = request.header("append-party", party);
        }
        let request = request.body(Body::from("x")).unwrap();
        let app = app.clone();
        async move {
            let response = app.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            (status, value["refused"].clone())
        }
    };
    let none = serde_json::Value::Null;
    assert_eq!(
        append("1", 0, Some("a")).await,
        (StatusCode::CREATED, none.clone())
    );
    for party in ["b", "c", "b"] {
        assert_eq!(append("2", 0, Some(party)).await.0, StatusCode::CONFLICT);
    }
    // Others are not told, and do not take it away.
    assert_eq!(
        append("3", 1, None).await,
        (StatusCode::CREATED, none.clone())
    );
    let (_, refused) = append("4", 2, Some("a")).await;
    assert_eq!(refused, serde_json::json!(["b", "c"]));
    assert_eq!(append("5", 3, Some("a")).await, (StatusCode::CREATED, none));
}
