use append_proxy::{
    router,
    tier::{Tier, TierConfig},
    AppendService, Config,
};
use axum::{
    extract::Request,
    http::{Method, StatusCode, Uri},
    middleware::{self, Next},
    response::IntoResponse,
    Router,
};
use bytes::Bytes;
use object_store::memory::InMemory;
use s3_proxy_client::{
    append::{self, AppendClient},
    database::{params, Error, Value},
};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::Notify, task::JoinHandle};

const TOKEN: &str = "local-test-token";
const DB_LOG: &str = "s3-proxy-client/db/v1/data";

struct Server {
    origin: Uri,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(app: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { origin, task }
    }

    fn client(&self) -> AppendClient {
        AppendClient::builder(self.origin.clone())
            .bearer_token(TOKEN)
            .allow_http(true)
            .build()
            .unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn app(store: Arc<InMemory>) -> Router {
    let service = Arc::new(AppendService::new(store, Config::default()).unwrap());
    router(service, Some(TOKEN.into()), 16)
}

#[tokio::test]
async fn append_client_uses_offsets_receipts_and_exact_ranges() {
    let server = Server::start(app(Arc::new(InMemory::new()))).await;
    let client = server.client();
    let key = "client/test caf\u{e9}+%";
    let unauthorized = AppendClient::builder(server.origin.clone())
        .allow_http(true)
        .build()
        .unwrap();
    assert!(matches!(
        unauthorized.length(key).await,
        Err(append::Error::Status(StatusCode::UNAUTHORIZED))
    ));
    assert_eq!(client.length(key).await.unwrap(), None);
    let first = Bytes::from_static(b"abc");
    let receipt = client
        .append(key, "first", first.clone(), Some(0))
        .await
        .unwrap()
        .receipt;
    assert!(matches!(
        client.append(key, "conflict", first.clone(), Some(0)).await,
        Err(append::Error::Status(StatusCode::CONFLICT))
    ));
    client
        .append(key, "last", Bytes::from_static(b"def"), Some(3))
        .await
        .unwrap();
    let retry = client.append(key, "first", first, Some(0)).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.receipt, receipt);
    assert_eq!(client.length(key).await.unwrap(), Some(6));
    assert_eq!(client.read_range(key, 1..5).await.unwrap(), b"bcde"[..]);
    assert!(matches!(
        client.read_range(key, 1..7).await,
        Err(append::Error::Response)
    ));
}

#[tokio::test]
async fn independent_handles_share_btree_and_sql_with_pinned_reads() {
    let server = Server::start(app(Arc::new(InMemory::new()))).await;
    let client = server.client();
    let mut writer = client.database("data").unwrap();
    let mut reader = server.client().database("data").unwrap();
    reader.begin().await.unwrap().commit().await.unwrap();
    assert_eq!(client.length(DB_LOG).await.unwrap(), None);

    let tx = writer.begin().await.unwrap();
    tx.execute("CREATE TABLE prices (key BLOB PRIMARY KEY, cents INT)", [])
        .unwrap();
    for key in [&b"b\xff"[..], b"b\0", b"a", b""] {
        tx.btree().insert(key, b"product").unwrap();
    }
    tx.execute(
        "INSERT INTO prices VALUES (?1, ?2)",
        params![b"a".as_slice(), 1599],
    )
    .unwrap();
    let pinned = reader.begin().await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(pinned.btree().get(b"a").unwrap(), None);
    drop(pinned);

    let tx = reader.begin().await.unwrap();
    assert_eq!(
        tx.btree()
            .scan(Some(b"b"), None, 2)
            .unwrap()
            .into_iter()
            .map(|entry| entry.key)
            .collect::<Vec<_>>(),
        [b"b\0".to_vec(), b"b\xff".to_vec()]
    );
    assert_eq!(tx.btree().scan(None, Some(b"a"), 10).unwrap()[0].key, b"");
    assert_eq!(
        tx.query(
            "SELECT b.value AS product, p.cents FROM shared_btree b JOIN prices p USING(key)",
            [],
        )
        .unwrap()
        .rows,
        vec![vec![Value::Blob(b"product".to_vec()), Value::Integer(1599)]]
    );
    assert!(tx.execute("DROP TABLE shared_btree", []).is_err());
    assert!(tx.execute("COMMIT", []).is_err());
    assert!(tx.query("SELECT 1; DELETE FROM shared_btree", []).is_err());
    assert!(tx.query("SELECT CAST(x'ff' AS TEXT)", []).is_err());
    assert!(tx.btree().remove(b"a").unwrap());
    tx.execute("UPDATE prices SET cents = 999", []).unwrap();
    drop(tx);

    let tx = writer.begin().await.unwrap();
    assert_eq!(tx.btree().get(b"a").unwrap().unwrap(), b"product");
    assert_eq!(
        tx.query("SELECT cents FROM prices", []).unwrap().rows,
        vec![vec![Value::Integer(1599)]]
    );
}

#[tokio::test]
async fn standalone_tree_commits_are_queryable_by_sql() {
    let server = Server::start(app(Arc::new(InMemory::new()))).await;
    let mut tree = server.client().btree("data").unwrap();
    let mut peer = server.client().btree("data").unwrap();
    let pinned = peer.begin().await.unwrap();
    let mut change = tree.begin().await.unwrap();
    change.insert(b"a", b"small");
    change.insert(b"b", b"medium");
    change.insert(b"c", b"large");
    change.commit().await.unwrap();
    assert_eq!(pinned.get(b"b"), None);
    drop(pinned);
    assert_eq!(peer.begin().await.unwrap().get(b"b").unwrap(), b"medium");

    let mut database = server.client().database("data").unwrap();
    let tx = database.begin().await.unwrap();
    let query = "SELECT value FROM shared_btree WHERE key > x'61' AND key <= x'63' ORDER BY key";
    let plan = tx
        .query(&format!("EXPLAIN QUERY PLAN {query}"), [])
        .unwrap();
    assert!(plan
        .rows
        .iter()
        .flatten()
        .any(|value| { matches!(value, Value::Text(text) if text.contains("key range")) }));
    assert_eq!(
        tx.query(query, []).unwrap().rows,
        [
            vec![Value::Blob(b"medium".to_vec())],
            vec![Value::Blob(b"large".to_vec())]
        ]
    );
    tx.btree().insert(b"b", b"updated").unwrap();
    tx.execute("CREATE TABLE items (id BLOB PRIMARY KEY)", [])
        .unwrap();
    tx.execute("INSERT INTO items VALUES (x'62')", []).unwrap();
    assert_eq!(
        tx.query(
            "SELECT b.value FROM items i JOIN shared_btree b ON i.id = b.key",
            [],
        )
        .unwrap()
        .rows,
        [vec![Value::Blob(b"updated".to_vec())]]
    );
    tx.commit().await.unwrap();
    let mut change = tree.begin().await.unwrap();
    assert_eq!(change.get(b"b").unwrap(), b"updated");
    assert!(!change.remove(b"missing"));
    assert!(change.remove(b"c"));
    change.commit().await.unwrap();

    let tx = database.begin().await.unwrap();
    assert!(tx
        .query("SELECT value FROM shared_btree WHERE key = x'63'", [])
        .unwrap()
        .rows
        .is_empty());
    assert_eq!(
        tx.query("SELECT count(*) FROM items", []).unwrap().rows,
        [vec![Value::Integer(1)]]
    );
    tx.execute("UPDATE items SET id = x'64'", []).unwrap();
    let mut change = tree.begin().await.unwrap();
    change.insert(b"d", b"new");
    change.commit().await.unwrap();
    assert!(matches!(tx.commit().await, Err(Error::Conflict)));
    let tx = database.begin().await.unwrap();
    assert_eq!(
        tx.query("SELECT id FROM items", []).unwrap().rows,
        [vec![Value::Blob(b"b".to_vec())]]
    );
    assert_eq!(tx.btree().get(b"d").unwrap().unwrap(), b"new");
}

#[tokio::test]
async fn legacy_sqlite_records_replay_into_the_btree() {
    let server = Server::start(app(Arc::new(InMemory::new()))).await;
    let client = server.client();
    let legacy = {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE shared_btree (key BLOB PRIMARY KEY, value BLOB NOT NULL) STRICT, WITHOUT ROWID;
             INSERT INTO shared_btree VALUES (x'61', x'31'), (x'62', x'32');
             CREATE TABLE inventory (count INTEGER NOT NULL);
             INSERT INTO inventory VALUES (18)",
        )
        .unwrap();
        let image = connection.serialize(rusqlite::MAIN_DB).unwrap();
        let (pages, remainder) = image.as_chunks::<4096>();
        assert!(remainder.is_empty());
        let count = (pages.len() as u32).to_be_bytes();
        let mut record = b"S3DBv1\0\0".to_vec();
        record.extend_from_slice(&count);
        record.extend_from_slice(&count);
        for (index, page) in pages.iter().enumerate() {
            record.extend_from_slice(&(index as u32).to_be_bytes());
            record.extend_from_slice(page);
        }
        let checksum = Sha256::digest(&record);
        record.extend_from_slice(&checksum);
        Bytes::from(record)
    };
    client
        .append(DB_LOG, "legacy-import", legacy, Some(0))
        .await
        .unwrap();
    let mut standalone = client.btree("data").unwrap();
    let mut tx = standalone.begin().await.unwrap();
    assert_eq!(tx.get(b"a").unwrap(), b"1");
    assert!(tx.remove(b"b"));
    tx.insert(b"c", b"3");
    tx.commit().await.unwrap();

    let mut database = client.database("data").unwrap();
    let tx = database.begin().await.unwrap();
    assert_eq!(
        tx.query("SELECT key, value FROM shared_btree ORDER BY key", [])
            .unwrap()
            .rows,
        [
            vec![Value::Blob(b"a".to_vec()), Value::Blob(b"1".to_vec())],
            vec![Value::Blob(b"c".to_vec()), Value::Blob(b"3".to_vec())]
        ]
    );
    tx.execute("UPDATE inventory SET count = count + 1", [])
        .unwrap();
    tx.commit().await.unwrap();
    let mut reopened = server.client().database("data").unwrap();
    let tx = reopened.begin().await.unwrap();
    assert_eq!(tx.btree().get(b"c").unwrap().unwrap(), b"3");
    assert_eq!(
        tx.query("SELECT count FROM inventory", []).unwrap().rows,
        [vec![Value::Integer(19)]]
    );
}

#[tokio::test]
async fn only_one_concurrent_writer_can_commit_the_same_snapshot() {
    let store = Arc::new(InMemory::new());
    let a = Server::start(app(store.clone())).await;
    let b = Server::start(app(store)).await;
    let mut first = a.client().database("data").unwrap();
    let mut second = b.client().database("data").unwrap();
    let tx = first.begin().await.unwrap();
    tx.execute("CREATE TABLE counter (value INTEGER NOT NULL)", [])
        .unwrap();
    tx.execute("INSERT INTO counter VALUES (0)", []).unwrap();
    tx.commit().await.unwrap();

    let tx_a = first.begin().await.unwrap();
    let tx_b = second.begin().await.unwrap();
    for tx in [&tx_a, &tx_b] {
        tx.execute("UPDATE counter SET value = value + 1", [])
            .unwrap();
    }
    let outcomes = tokio::join!(tx_a.commit(), tx_b.commit());
    assert!(matches!(
        outcomes,
        (Ok(()), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(()))
    ));

    let tx = second.begin().await.unwrap();
    assert_eq!(
        tx.query("SELECT value FROM counter", []).unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    tx.execute("UPDATE counter SET value = value + 1", [])
        .unwrap();
    tx.commit().await.unwrap();
    let tx = first.begin().await.unwrap();
    assert_eq!(
        tx.query("SELECT value FROM counter", []).unwrap().rows,
        vec![vec![Value::Integer(2)]]
    );
}

#[tokio::test]
async fn lost_reply_resolves_the_original_commit_after_another_writer() {
    let store = Arc::new(InMemory::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let faulty =
        app(store.clone()).layer(middleware::from_fn(move |request: Request, next: Next| {
            let calls = calls.clone();
            async move {
                if request.method() == Method::POST {
                    match calls.fetch_add(1, Ordering::Relaxed) {
                        0 => {
                            assert_eq!(next.run(request).await.status(), StatusCode::CREATED);
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        1 => return StatusCode::TOO_MANY_REQUESTS.into_response(),
                        _ => {}
                    }
                }
                next.run(request).await
            }
        }));
    let faulty = Server::start(faulty).await;
    let healthy = Server::start(app(store)).await;
    let mut writer = faulty.client().database("data").unwrap();
    let mut peer = healthy.client().database("data").unwrap();
    let tx = writer.begin().await.unwrap();
    tx.execute("CREATE TABLE events (name TEXT)", []).unwrap();
    tx.execute("INSERT INTO events VALUES ('original')", [])
        .unwrap();
    assert!(matches!(tx.commit().await, Err(Error::CommitUnknown(_))));
    assert!(matches!(writer.begin().await, Err(Error::PendingCommit)));
    assert!(matches!(
        writer.retry_commit().await,
        Err(Error::CommitUnknown(_))
    ));

    let tx = peer.begin().await.unwrap();
    tx.execute("INSERT INTO events VALUES ('peer')", [])
        .unwrap();
    tx.commit().await.unwrap();
    let length = healthy.client().length(DB_LOG).await.unwrap();
    assert!(writer.retry_commit().await.unwrap());
    assert!(!writer.retry_commit().await.unwrap());
    assert_eq!(healthy.client().length(DB_LOG).await.unwrap(), length);
    let tx = writer.begin().await.unwrap();
    assert_eq!(
        tx.query("SELECT name FROM events ORDER BY rowid", [])
            .unwrap()
            .rows,
        [
            vec![Value::Text("original".into())],
            vec![Value::Text("peer".into())]
        ]
    );
}

#[tokio::test]
async fn cancelled_commit_can_recover_its_receipt() {
    let written = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let first_post = Arc::new(AtomicBool::new(true));
    let router = app(Arc::new(InMemory::new())).layer(middleware::from_fn({
        let (written, finish) = (written.clone(), finish.clone());
        move |request: Request, next: Next| {
            let (written, finish, first_post) =
                (written.clone(), finish.clone(), first_post.clone());
            async move {
                let gate =
                    request.method() == Method::POST && first_post.swap(false, Ordering::Relaxed);
                let response = next.run(request).await;
                if gate {
                    assert_eq!(response.status(), StatusCode::CREATED);
                    written.notify_one();
                    finish.notified().await;
                }
                response
            }
        }
    }));
    let server = Server::start(router).await;
    let client = server.client();
    let mut database = client.database("data").unwrap();
    let tx = database.begin().await.unwrap();
    tx.btree().insert(b"k", b"v").unwrap();
    let mut commit = Box::pin(tx.commit());
    tokio::select! {
        result = &mut commit => panic!("commit completed while reply was held: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), written.notified()) => result.unwrap(),
    }
    drop(commit);
    finish.notify_one();
    let length = client.length(DB_LOG).await.unwrap();
    assert!(database.retry_commit().await.unwrap());
    assert_eq!(client.length(DB_LOG).await.unwrap(), length);
    let tx = database.begin().await.unwrap();
    assert_eq!(tx.btree().get(b"k").unwrap().unwrap(), b"v");
}

#[tokio::test]
async fn replay_spans_range_boundaries_and_appends_only_changed_pages() {
    let server = Server::start(app(Arc::new(InMemory::new()))).await;
    let client = server.client();
    let mut database = client.database("data").unwrap();
    let tx = database.begin().await.unwrap();
    tx.execute(
        "CREATE TABLE payloads (id INTEGER PRIMARY KEY, value BLOB)",
        [],
    )
    .unwrap();
    tx.commit().await.unwrap();
    for id in 1..=3 {
        let tx = database.begin().await.unwrap();
        tx.execute("INSERT INTO payloads VALUES (?1, zeroblob(520000))", [id])
            .unwrap();
        tx.commit().await.unwrap();
    }
    let original = client.length(DB_LOG).await.unwrap().unwrap();
    assert!(original > 1024 * 1024);

    let mut reopened = client.database("data").unwrap();
    let tx = reopened.begin().await.unwrap();
    let rows = tx
        .query("SELECT sum(length(value)) FROM payloads", [])
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Value::Integer(1_560_000)]]);
    tx.btree().insert(b"meta", b"small change").unwrap();
    tx.commit().await.unwrap();
    let updated = client.length(DB_LOG).await.unwrap().unwrap();
    assert!(updated - original < 16 * 1024);
    let tx = reopened.begin().await.unwrap();
    tx.execute("INSERT INTO payloads VALUES (4, zeroblob(1100000))", [])
        .unwrap();
    assert!(matches!(tx.commit().await, Err(Error::CommitTooLarge)));
    assert_eq!(client.length(DB_LOG).await.unwrap(), Some(updated));

    client
        .append(
            DB_LOG,
            "incomplete-frame",
            Bytes::from_static(b"S3DBv1\0\0"),
            Some(updated),
        )
        .await
        .unwrap();
    assert!(matches!(reopened.begin().await, Err(Error::InvalidLog(offset)) if offset == updated));
}

#[tokio::test]
async fn opens_committed_sql_after_ssd_tier_restarts() {
    let directory = tempfile::tempdir().unwrap();
    let open = || {
        Tier::open(
            Config::default(),
            TierConfig {
                directory: Some(directory.path().to_owned()),
                node_id: 1,
                peers: Default::default(),
                peer_token: None,
                shards: 1,
                state_bytes: 32 * 1024 * 1024,
                drain_batch_bytes: 0,
                drain_batch_records: 64,
                archive_id: None,
            },
            None,
        )
    };
    {
        let server =
            Server::start(open().await.unwrap().router(Some(TOKEN.into()), 16, false)).await;
        let mut database = server.client().database("data").unwrap();
        let tx = database.begin().await.unwrap();
        tx.execute("CREATE TABLE restart (value INTEGER)", [])
            .unwrap();
        tx.execute("INSERT INTO restart VALUES (42)", []).unwrap();
        tx.btree().insert(b"ready", b"yes").unwrap();
        tx.commit().await.unwrap();
    }
    let tier = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match open().await {
                Ok(tier) => break tier,
                Err(error)
                    if matches!(
                        error.downcast_ref::<std::fs::TryLockError>(),
                        Some(std::fs::TryLockError::WouldBlock)
                    ) =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("could not reopen SSD tier: {error:#}"),
            }
        }
    })
    .await
    .unwrap();
    let server = Server::start(tier.router(Some(TOKEN.into()), 16, false)).await;
    let mut reopened = server.client().database("data").unwrap();
    let tx = reopened.begin().await.unwrap();
    assert_eq!(tx.btree().get(b"ready").unwrap().unwrap(), b"yes");
    assert_eq!(
        tx.query("SELECT value FROM restart", []).unwrap().rows,
        vec![vec![Value::Integer(42)]]
    );
}
