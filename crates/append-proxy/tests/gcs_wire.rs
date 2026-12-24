//! Runs the `append-proxy` binary against an emulator of the Google Cloud
//! Storage XML API. The emulator enforces generation conditions as documented.
//! It is no qualification of the real service.
use axum::{
    body::Bytes,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use s3_proxy_client::append::AppendClient;
use std::{
    collections::BTreeMap,
    path::Path,
    process::Stdio,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    process::{Child, Command},
    time::sleep,
};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    generation: AtomicU64,
    refused: AtomicU64,
    ignore_conditions: bool,
}

async fn serve(State(bucket): State<Arc<Bucket>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let key = percent_encoding::percent_decode_str(parts.uri.path())
        .decode_utf8()
        .unwrap()
        .into_owned();
    assert!(key.starts_with("/test-bucket/"), "{key}");
    let header = |name: &str| parts.headers.get(name).map(|v| v.to_str().unwrap());
    let body = axum::body::to_bytes(body, 1 << 24).await.unwrap();
    let mut objects = bucket.objects.lock().unwrap();
    let current = objects.get(&key).cloned();
    match parts.method {
        Method::PUT => {
            // Google documents If-Match for reads only, so writes must not rely on it.
            assert!(header("if-match").is_none() && header("if-none-match").is_none());
            let expected = header("x-goog-if-generation-match").map(|v| v.parse::<u64>().unwrap());
            let found = current.map_or(0, |(_, generation)| generation);
            if !bucket.ignore_conditions && expected.is_some_and(|expected| expected != found) {
                bucket.refused.fetch_add(1, Ordering::Relaxed);
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            let generation = bucket.generation.fetch_add(1, Ordering::Relaxed) + 1;
            objects.insert(key, (body, generation));
            versioned(generation, Bytes::new()).into_response()
        }
        Method::GET | Method::HEAD => {
            let Some((data, generation)) = current else {
                return StatusCode::NOT_FOUND.into_response();
            };
            if header("if-none-match") == Some(&format!("\"etag-{generation}\"")) {
                return StatusCode::NOT_MODIFIED.into_response();
            }
            let Some(range) = header("range") else {
                return versioned(generation, data).into_response();
            };
            let (start, end) = range
                .strip_prefix("bytes=")
                .and_then(|r| r.split_once('-'))
                .unwrap();
            let start = start.parse::<usize>().unwrap();
            let end = end
                .parse::<usize>()
                .map_or(data.len(), |end| (end + 1).min(data.len()));
            let content = format!("bytes {start}-{}/{}", end - 1, data.len());
            (
                StatusCode::PARTIAL_CONTENT,
                [(header::CONTENT_RANGE, content)],
                versioned(generation, data.slice(start..end)),
            )
                .into_response()
        }
        Method::DELETE => {
            objects.remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        method => panic!("unexpected {method}"),
    }
}

fn versioned(generation: u64, body: Bytes) -> impl IntoResponse {
    let headers = [
        ("etag", format!("\"etag-{generation}\"")),
        ("x-goog-generation", generation.to_string()),
        ("last-modified", "Thu, 24 Dec 2026 00:00:00 GMT".into()),
    ];
    (headers, body)
}

async fn emulator(bucket: Arc<Bucket>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(serve).with_state(bucket);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

fn proxy(origin: &str, arguments: &[&str]) -> Command {
    let key = serde_json::json!({
        "gcs_base_url": origin, "disable_oauth": true,
        "client_email": "", "private_key": "", "private_key_id": "",
    });
    let mut command = Command::new(env!("CARGO_BIN_EXE_append-proxy"));
    command
        .args(["--bucket", "gs://test-bucket", "--allow-http"])
        .args(arguments)
        .env("GOOGLE_SERVICE_ACCOUNT_KEY", key.to_string())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

async fn prepare(origin: &str, directory: &Path, more: &[&str]) -> Result<(), String> {
    let mut arguments = vec!["--prepare", "--ssd-dir", directory.to_str().unwrap()];
    arguments.extend(more);
    let output = proxy(origin, &arguments).output().await.unwrap();
    if output.status.success() {
        return Ok(());
    }
    Err(String::from_utf8(output.stderr).unwrap())
}

async fn start(origin: &str, arguments: &[&str]) -> (Child, AppendClient) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let listen = format!("127.0.0.1:{port}");
    let child = proxy(origin, arguments)
        .args(["--listen", &listen])
        .spawn()
        .unwrap();
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(&listen).await.is_ok() {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    let client = AppendClient::builder(format!("http://{listen}").parse().unwrap())
        .allow_http(true)
        .build()
        .unwrap();
    (child, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn proxies_share_a_log_in_a_google_bucket() {
    let bucket = Arc::<Bucket>::default();
    let origin = emulator(bucket.clone()).await;
    let (_first, first) = start(&origin, &["--max-inflight", "64"]).await;
    let (_second, second) = start(&origin, &["--max-inflight", "64"]).await;
    let writes = (0..40).map(|i| {
        let client = if i % 2 == 0 { &first } else { &second };
        async move {
            let id = format!("write-{i}");
            client
                .append("log", &id, format!("{i:03};").into(), None)
                .await
        }
    });
    for reply in futures::future::join_all(writes).await {
        reply.unwrap();
    }
    let log = first.read_range("log", 0..160).await.unwrap();
    let mut records: Vec<_> = log.chunks(4).map(<[u8]>::to_vec).collect();
    records.sort();
    let expected: Vec<_> = (0..40).map(|i| format!("{i:03};").into_bytes()).collect();
    assert_eq!(records, expected);
    // Otherwise the writers never raced, and this proves nothing.
    assert!(bucket.refused.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn prepare_ties_a_node_to_its_disk_and_a_prefix_to_its_nodes() {
    let origin = emulator(Arc::default()).await;
    let disks = tempfile::tempdir().unwrap();
    let disk = |name: &str| disks.path().join(name);
    let peers = "1=https://a:8443,2=https://b:8443,3=https://c:8443";
    let voter = |id| ["--raft-peers", peers, "--node-id", id];

    prepare(&origin, &disk("a"), &voter("1")).await.unwrap();
    prepare(&origin, &disk("a"), &voter("1")).await.unwrap();
    prepare(&origin, &disk("b"), &voter("2")).await.unwrap();
    let error = prepare(&origin, &disk("empty"), &voter("1"))
        .await
        .unwrap_err();
    assert!(error.contains("ran with another disk"), "{error}");
    let error = prepare(&origin, &disk("b"), &voter("1")).await.unwrap_err();
    assert!(error.contains("ran with another disk"), "{error}");
    let error = prepare(&origin, &disk("a"), &[]).await.unwrap_err();
    assert!(error.contains("other nodes or shards"), "{error}");
    prepare(&origin, &disk("other"), &["--prefix", "new"])
        .await
        .unwrap();
}

#[tokio::test]
async fn prepare_rejects_a_bucket_that_ignores_conditions() {
    let bucket = Bucket {
        ignore_conditions: true,
        ..Default::default()
    };
    let origin = emulator(Arc::new(bucket)).await;
    let disk = tempfile::tempdir().unwrap();
    let error = prepare(&origin, disk.path(), &[]).await.unwrap_err();
    assert!(error.contains("required to be absent"), "{error}");
}
