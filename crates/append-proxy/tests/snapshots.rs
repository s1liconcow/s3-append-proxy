//! On-disk compatibility, range selection and offline mark safety.
use append_core::{digest_hex, manifest_key, Manifest};
use append_proxy::{router_with_retirement, AppendService, Config, ProxyError};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{memory::InMemory, path::Path, ObjectStore};
use serde_json::Value;
use std::sync::Arc;
use tower::ServiceExt;

fn path(name: &str) -> Path {
    Path::from(format!("{}/{name}", Config::default().prefix))
}

async fn root(store: &InMemory) -> Bytes {
    store
        .get(&path(&manifest_key("log")))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
}

async fn range(service: &AppendService, header: &str) -> Vec<u8> {
    service
        .read("log", Some(header))
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .concat()
}

#[tokio::test]
async fn v1_upgrades_on_new_commit_only_and_preserves_all_receipts_at_capacity() {
    let store = Arc::new(InMemory::new());
    let config = Config {
        max_entries: 132,
        ..Config::default()
    };
    let service = AppendService::new(store.clone(), config.clone()).unwrap();
    let legacy = service.clone().with_flat_manifests(true);
    let mut receipts = Vec::new();
    let mut expected = Vec::new();
    for i in 0..130u8 {
        let input = vec![i; 1 + i as usize % 7];
        let reply = legacy
            .append(
                "log",
                &i.to_string(),
                Bytes::from(input.clone()),
                Some(expected.len() as u64),
            )
            .await
            .unwrap();
        receipts.push((reply.receipt, input.clone()));
        expected.extend(input);
    }
    let old = root(&store).await;
    let original: Manifest = serde_json::from_slice(&old).unwrap();
    assert_eq!(original.entries.len(), 130);
    let pinned = service.snapshot("log").await.unwrap();
    assert_eq!(pinned.manifest, original);
    assert!(
        service
            .append("log", "0", Bytes::from_static(&[0]), Some(0))
            .await
            .unwrap()
            .replayed
    );
    assert_eq!(old, root(&store).await);
    service
        .append("log", "new", Bytes::from_static(b"!"), None)
        .await
        .unwrap();
    expected.push(b'!');
    // A compatibility writer can keep using a log that has already upgraded.
    legacy
        .append("log", "last", Bytes::from_static(b"?"), None)
        .await
        .unwrap();
    expected.push(b'?');
    let bytes = root(&store).await;
    let tree: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(tree["format"], 2);
    assert_eq!(tree["pages"].as_array().unwrap().len(), 2);
    assert_eq!(tree["entries"].as_array().unwrap().len(), 4);
    let cold = AppendService::new(store.clone(), config).unwrap();
    for (receipt, data) in &receipts {
        let result = cold
            .append(
                "log",
                &receipt.request_id,
                Bytes::copy_from_slice(data),
                Some(receipt.offset),
            )
            .await
            .unwrap();
        assert!(result.replayed);
        assert_eq!(result.receipt, *receipt);
    }
    for (bytes, offset) in [(b"x".as_slice(), Some(0)), (&[0], None)] {
        assert!(matches!(
            cold.append("log", "0", Bytes::copy_from_slice(bytes), offset)
                .await,
            Err(ProxyError::Conflict(_))
        ));
    }
    assert!(matches!(
        cold.append("log", "over", Bytes::from_static(b"x"), None)
            .await,
        Err(ProxyError::Full)
    ));
    assert_eq!(root(&store).await, bytes);
    assert_eq!(range(&cold, "bytes=0-").await, expected);
    for index in [64, 128] {
        let at = receipts[index].0.offset as usize;
        assert_eq!(
            range(&cold, &format!("bytes={}-{}", at - 3, at + 2)).await,
            expected[at - 3..at + 3]
        );
    }
    assert_eq!(
        cold.read_snapshot(pinned, None)
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat(),
        expected[..expected.len() - 2]
    );
}

#[tokio::test]
async fn corrupt_pages_fail_closed_but_do_not_block_unrelated_ranges_or_head() {
    let store = Arc::new(InMemory::new());
    let service = Arc::new(AppendService::new(store.clone(), Config::default()).unwrap());
    for i in 0..129 {
        service
            .append("log", &i.to_string(), Bytes::from(vec![i]), None)
            .await
            .unwrap();
    }
    let bytes = root(&store).await;
    let mut doc: Value = serde_json::from_slice(&bytes).unwrap();
    let page = path(&format!(
        "snapshots/{}",
        doc["pages"][0]["span"]["sha256"].as_str().unwrap()
    ));
    let original = store.get(&page).await.unwrap().bytes().await.unwrap();
    let mut damaged = original.to_vec();
    damaged[0] ^= 1;
    store.put(&page, damaged.into()).await.unwrap();
    let stale = path(&format!("snapshots/{}", digest_hex(b"orphan")));
    store
        .put(&stale, Bytes::from_static(b"orphan").into())
        .await
        .unwrap();
    let unknown = path("snapshots/operator-file");
    store
        .put(&unknown, Bytes::from_static(b"keep").into())
        .await
        .unwrap();
    assert_eq!(range(&service, "bytes=64-65").await, [64, 65]);
    assert_eq!(range(&service, "bytes=-1").await, [128]);
    assert!(matches!(
        service.read("log", Some("bytes=63-64")).await,
        Err(ProxyError::Corrupt)
    ));
    assert!(matches!(
        service
            .append("log", "0", Bytes::from_static(&[0]), None)
            .await,
        Err(ProxyError::Corrupt)
    ));
    assert_eq!(root(&store).await, bytes);
    let app = router_with_retirement(service.clone(), None, 2, true);
    let url = "/v1/objects/log";
    let head = app
        .clone()
        .oneshot(Request::head(url).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(head.headers()["content-length"], "129");
    let tag = &head.headers()["etag"];
    let unchanged = app
        .clone()
        .oneshot(
            Request::get(url)
                .header("if-none-match", tag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unchanged.status(), StatusCode::NOT_MODIFIED);
    assert!(service.collect_offline(true).await.is_err());
    assert!(store.head(&stale).await.is_ok());
    store.put(&page, original.into()).await.unwrap();

    // A changed filter must never let a committed id through as a new write.
    doc["pages"][0]["ids"][0] = Value::from(0);
    store
        .put(
            &path(&manifest_key("log")),
            serde_json::to_vec(&doc).unwrap().into(),
        )
        .await
        .unwrap();
    assert!(matches!(
        service
            .append("log", "0", Bytes::from_static(&[0]), None)
            .await,
        Err(ProxyError::Corrupt)
    ));
    store
        .put(&path(&manifest_key("log")), bytes.into())
        .await
        .unwrap();
    let preview = service.collect_offline(false).await.unwrap();
    assert_eq!(
        (
            preview.orphan_segments,
            preview.orphan_snapshots,
            preview.deleted_snapshots
        ),
        (0, 1, 0)
    );
    let applied = service.collect_offline(true).await.unwrap();
    assert_eq!(
        (applied.deleted_segments, applied.deleted_snapshots),
        (0, 1)
    );
    assert!(store.head(&page).await.is_ok());
    assert!(store.head(&unknown).await.is_ok());
    assert_eq!(range(&service, "bytes=0-1").await, [0, 1]);
    let retired = app
        .oneshot(
            Request::delete(url)
                .header("if-match", tag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retired.status(), StatusCode::NO_CONTENT);
    let applied = service.collect_offline(true).await.unwrap();
    assert_eq!(
        (applied.deleted_segments, applied.deleted_snapshots),
        (129, 2)
    );
    assert!(matches!(
        service.snapshot("log").await,
        Err(ProxyError::Retired)
    ));
}
