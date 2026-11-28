//! Exercise the native S3 listener through actual upstream HTTP connections.
use append_proxy::s3::{self, GatewayConfig, StorageTier};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use bytes::Bytes;
use futures::stream;
use http_body::Frame;
use http_body_util::{BodyExt, StreamBody};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinHandle,
};

struct Server {
    address: SocketAddr,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { address, task }
    }

    fn origin(&self) -> String {
        format!("http://{}", self.address)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn gateway(upstream: &Server, storage: Option<StorageTier>, local_bytes: usize) -> Server {
    let router = s3::router(GatewayConfig {
        upstream: upstream.origin().parse().unwrap(),
        region: "us-east-1".into(),
        frontend_credentials: None,
        storage,
        local_bytes,
        max_inflight: 16,
        allow_http: true,
    })
    .await
    .unwrap();
    Server::start(router).await
}

#[derive(Clone)]
struct Object {
    content: Bytes,
    etag: &'static str,
    metadata: &'static str,
}

#[derive(Default)]
struct Origin {
    object: Mutex<Option<Object>>,
    denied: AtomicBool,
    hold_download: AtomicBool,
}

async fn objects(State(origin): State<Arc<Origin>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if origin.denied.load(Ordering::Relaxed) {
        return (
            StatusCode::FORBIDDEN,
            "<Error><Code>AccessDenied</Code></Error>",
        )
            .into_response();
    }
    match parts.method {
        Method::PUT => {
            let body = body.collect().await.unwrap().to_bytes();
            if parts.headers.contains_key(header::IF_NONE_MATCH)
                && origin.object.lock().await.is_some()
            {
                return (
                    StatusCode::PRECONDITION_FAILED,
                    "<Error><Code>PreconditionFailed</Code></Error>",
                )
                    .into_response();
            }
            *origin.object.lock().await = Some(Object {
                content: body,
                etag: "\"stage\"",
                metadata: "initial",
            });
            (StatusCode::OK, [(header::ETAG, "\"stage\"")]).into_response()
        }
        Method::GET | Method::HEAD => {
            let Some(object) = origin.object.lock().await.clone() else {
                return (
                    StatusCode::NOT_FOUND,
                    "<Error><Code>NoSuchKey</Code></Error>",
                )
                    .into_response();
            };
            let mut response = Response::builder()
                .header(header::ETAG, object.etag)
                .header("x-amz-meta-label", object.metadata);
            let mut content = object.content;
            if let Some(range) = parts.headers.get(header::RANGE) {
                assert_eq!(range, "bytes=1-3");
                response = response.status(StatusCode::PARTIAL_CONTENT).header(
                    header::CONTENT_RANGE,
                    format!("bytes 1-3/{}", content.len()),
                );
                content = content.slice(1..4);
            }
            response = response.header(header::CONTENT_LENGTH, content.len());
            let hold = origin.hold_download.load(Ordering::Relaxed);
            let body = if parts.method == Method::HEAD {
                Body::empty()
            } else {
                Body::from_stream(stream::once(async move {
                    if hold {
                        // A hit must complete while the origin supplies headers
                        // but has not provided any payload.
                        std::future::pending::<()>().await;
                    }
                    Ok::<_, std::io::Error>(content)
                }))
            };
            response.body(body).unwrap()
        }
        Method::DELETE => {
            *origin.object.lock().await = None;
            StatusCode::NO_CONTENT.into_response()
        }
        method => panic!("unexpected fixture method {method}"),
    }
}

#[tokio::test]
async fn both_tiers_serve_validated_bytes_and_preserve_upstream_authority() {
    let directory = tempfile::tempdir().unwrap();
    for tier in [
        StorageTier::Memory,
        StorageTier::Ssd(directory.path().to_owned()),
    ] {
        let origin = Arc::new(Origin::default());
        let upstream =
            Server::start(Router::new().fallback(objects).with_state(origin.clone())).await;
        let proxy = gateway(&upstream, Some(tier), 64).await;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let object = format!("{}/bucket/object", proxy.origin());
        let put = http.put(&object).body("original").send().await.unwrap();
        assert_eq!(put.status(), StatusCode::OK);

        origin.hold_download.store(true, Ordering::Relaxed);
        let full = http.get(&object).send().await.unwrap();
        assert_eq!(full.headers()["x-append-cache"], "HIT");
        assert_eq!(full.bytes().await.unwrap(), "original");
        let range = http
            .get(&object)
            .header(header::RANGE, "bytes=1-3")
            .send()
            .await
            .unwrap();
        assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 1-3/8");
        assert_eq!(range.headers()["x-append-cache"], "HIT");
        assert_eq!(range.bytes().await.unwrap(), "rig");

        // Metadata can change without creating a different payload ETag.
        origin.object.lock().await.as_mut().unwrap().metadata = "updated-metadata";
        let metadata = http.get(&object).send().await.unwrap();
        assert_eq!(metadata.headers()["x-amz-meta-label"], "updated-metadata");
        assert_eq!(metadata.bytes().await.unwrap(), "original");

        let conditional = http
            .put(&object)
            .header(header::IF_NONE_MATCH, "*")
            .body("rejected")
            .send()
            .await
            .unwrap();
        assert_eq!(conditional.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            http.get(&object)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "original"
        );
        origin.denied.store(true, Ordering::Relaxed);
        let denied = http.get(&object).send().await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert!(!denied.headers().contains_key("x-append-cache"));
        assert!(denied.text().await.unwrap().contains("AccessDenied"));

        // Another gateway or a direct S3 client can change the object.
        origin.denied.store(false, Ordering::Relaxed);
        origin.hold_download.store(false, Ordering::Relaxed);
        *origin.object.lock().await = Some(Object {
            content: Bytes::from_static(b"replaced"),
            etag: "\"remote\"",
            metadata: "upstream",
        });
        let changed = http.get(&object).send().await.unwrap();
        assert_eq!(changed.headers()["x-append-cache"], "MISS");
        assert_eq!(changed.bytes().await.unwrap(), "replaced");
        origin.hold_download.store(true, Ordering::Relaxed);
        assert_eq!(
            http.get(&object)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "replaced"
        );
        let deletion = http.delete(&object).send().await.unwrap();
        assert_eq!(deletion.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            http.get(&object).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }
}

#[tokio::test]
async fn signature_preserving_mode_keeps_path_query_headers_and_trailers() {
    const PATH: &str =
        "/bucket/a/../b//slash%2Fpart?uploadId=A%2BB%2F&partNumber=1&x-id=UploadPart";
    async fn wire(request: Request) -> Response {
        assert_eq!(request.method(), Method::PUT);
        assert_eq!(request.uri().path_and_query().unwrap().as_str(), PATH);
        assert_eq!(request.headers()[header::HOST], "signing.example");
        assert_eq!(
            request.headers()[header::AUTHORIZATION],
            "sample-upstream-signature"
        );
        assert!(!request.headers().contains_key("x-hop"));
        assert_eq!(request.headers()[header::TE], "trailers");
        let received = request.into_body().collect().await.unwrap();
        assert_eq!(
            received.trailers().unwrap()["x-amz-checksum-crc32"],
            "fixture"
        );
        assert_eq!(received.to_bytes(), "part");
        let mut trailers = HeaderMap::new();
        trailers.insert("x-upstream-result", HeaderValue::from_static("passed"));
        let frames = [
            Ok::<_, std::io::Error>(Frame::data(Bytes::from_static(b"part saved"))),
            Ok(Frame::trailers(trailers)),
        ];
        Response::builder()
            .status(StatusCode::ACCEPTED)
            .header(header::TRAILER, "x-upstream-result")
            .body(Body::new(StreamBody::new(stream::iter(frames))))
            .unwrap()
    }

    let upstream = Server::start(Router::new().fallback(wire)).await;
    let proxy = gateway(&upstream, Some(StorageTier::Memory), 64).await;
    let mut stream = TcpStream::connect(proxy.address).await.unwrap();
    let request = format!(
        "PUT {PATH} HTTP/1.1\r\nHost: signing.example\r\n\
         Authorization: sample-upstream-signature\r\n\
         Transfer-Encoding: chunked\r\nTrailer: x-amz-checksum-crc32\r\n\
         TE: trailers\r\nConnection: close, TE, x-hop\r\nx-hop: discard\r\n\r\n\
         4\r\npart\r\n0\r\nx-amz-checksum-crc32: fixture\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 202 "), "{response}");
    assert!(response.contains("part saved"), "{response}");
    assert!(response.contains("x-upstream-result: passed"), "{response}");
}

#[tokio::test]
async fn objects_above_the_staging_budget_are_streamed() {
    let origin = Arc::new(Origin::default());
    let upstream = Server::start(Router::new().fallback(objects).with_state(origin)).await;
    let proxy = gateway(&upstream, Some(StorageTier::Memory), 64).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let object = format!("{}/bucket/large", proxy.origin());
    let expected = vec![42; 128 * 1024];
    assert!(http
        .put(&object)
        .body(expected.clone())
        .send()
        .await
        .unwrap()
        .status()
        .is_success());
    let response = http.get(&object).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers().contains_key("x-append-cache"));
    assert_eq!(response.bytes().await.unwrap(), expected);
}

#[tokio::test]
async fn sdk_signatures_and_presigned_urls_are_verified_then_resigned_for_upstream() {
    use object_store::{
        aws::AmazonS3Builder, path::Path, signer::Signer, ClientOptions, ObjectStore,
    };

    async fn validate(State(origin): State<String>, request: Request) -> Response {
        assert_eq!(request.headers()[header::HOST], origin);
        let authorization = request.headers()[header::AUTHORIZATION].to_str().unwrap();
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=upstream-fixture/"));
        assert_eq!(
            request.headers()["x-amz-security-token"],
            "upstream-session"
        );
        assert_eq!(request.uri().path(), "/test-bucket/a%20b/%E2%98%83");
        assert!(request.uri().query().is_none());
        Response::builder()
            .header(header::CONTENT_LENGTH, "6")
            .header(header::LAST_MODIFIED, "Wed, 21 Oct 2015 07:28:00 GMT")
            .header(header::ETAG, "\"opaque\"")
            .body(Body::from("signed"))
            .unwrap()
    }

    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = upstream_listener.local_addr().unwrap();
    let app = Router::new()
        .fallback(validate)
        .with_state(upstream.to_string());
    let _server = Server {
        address: upstream,
        task: tokio::spawn(async move { axum::serve(upstream_listener, app).await.unwrap() }),
    };
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = proxy.local_addr().unwrap();
    drop(proxy);
    let _process = tokio::process::Command::new(env!("CARGO_BIN_EXE_append-proxy"))
        .env("APPEND_S3_API_ACCESS_KEY_ID", "frontend-fixture")
        .env("APPEND_S3_API_SECRET_ACCESS_KEY", "frontend-secret")
        .env("AWS_ACCESS_KEY_ID", "upstream-fixture")
        .env("AWS_SECRET_ACCESS_KEY", "upstream-secret")
        .env("AWS_SESSION_TOKEN", "upstream-session")
        .args([
            "--s3-api-upstream",
            &format!("http://{upstream}"),
            "--allow-http",
            "--region",
            "us-east-1",
            "--listen",
            &proxy_address.to_string(),
            "--memory",
        ])
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while TcpStream::connect(proxy_address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();

    let client = |secret: &str| {
        AmazonS3Builder::new()
            .with_bucket_name("test-bucket")
            .with_region("us-east-1")
            .with_access_key_id("frontend-fixture")
            .with_secret_access_key(secret)
            .with_endpoint(format!("http://{proxy_address}"))
            .with_virtual_hosted_style_request(false)
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .build()
            .unwrap()
    };
    let key = Path::parse("a b/☃").unwrap();
    let store = client("frontend-secret");
    let result = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(result, "signed");

    let url = store
        .signed_url(Method::GET, &key, Duration::from_secs(60))
        .await
        .unwrap();
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let reply = http.get(url).send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.bytes().await.unwrap(), "signed");

    assert!(matches!(
        client("wrong").get(&key).await,
        Err(object_store::Error::PermissionDenied { .. })
    ));
}

async fn signed_proxy(
    upstream: &Server,
    ttl_ms: u32,
    capacity: usize,
) -> (tokio::process::Child, SocketAddr) {
    signed_proxy_with(upstream, ttl_ms, capacity, &["--memory"]).await
}

async fn signed_proxy_with(
    upstream: &Server,
    ttl_ms: u32,
    capacity: usize,
    storage: &[&str],
) -> (tokio::process::Child, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let process = tokio::process::Command::new(env!("CARGO_BIN_EXE_append-proxy"))
        .env("APPEND_S3_API_ACCESS_KEY_ID", "frontend-fixture")
        .env("APPEND_S3_API_SECRET_ACCESS_KEY", "frontend-secret")
        .env("AWS_ACCESS_KEY_ID", "upstream-fixture")
        .env("AWS_SECRET_ACCESS_KEY", "upstream-secret")
        .args([
            "--s3-api-upstream",
            &upstream.origin(),
            "--s3-cache-ttl-ms",
            &ttl_ms.to_string(),
            "--local-state-bytes",
            &capacity.to_string(),
            "--allow-http",
            "--region",
            "us-east-1",
            "--listen",
            &address.to_string(),
        ])
        .args(storage)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (process, address)
}

fn signed_client(address: SocketAddr, secret: &str) -> s3_proxy_client::Client {
    s3_proxy_client::Client::builder(
        format!("http://{address}").parse().unwrap(),
        "us-east-1",
        s3_proxy_client::Credentials::new("frontend-fixture", secret),
    )
    .allow_http(true)
    .header_timeout(Duration::from_secs(3))
    .build()
    .unwrap()
}

#[derive(Default)]
struct CacheOrigin {
    value: Mutex<Bytes>,
    hold_read: AtomicBool,
    read_started: tokio::sync::Notify,
    release_read: tokio::sync::Notify,
    write_started: tokio::sync::Notify,
    release_write: tokio::sync::Notify,
}

async fn cached_operations(State(origin): State<Arc<CacheOrigin>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    assert!(parts.headers[header::AUTHORIZATION]
        .to_str()
        .unwrap()
        .starts_with("AWS4-HMAC-SHA256 Credential=upstream-fixture/"));
    if parts.headers["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD" {
        return StatusCode::FORBIDDEN.into_response();
    }
    let query = parts.uri.query().unwrap_or_default();
    match (parts.method, query) {
        (Method::GET, "list-type=2" | "list-type=2&prefix=race") => {
            let payload = origin.value.lock().await.clone();
            let hold = origin.hold_read.swap(false, Ordering::Relaxed);
            // List responses often arrive chunked, including on HTTP/1.1.
            let first = stream::once(async move {
                if hold {
                    origin.read_started.notify_one();
                    origin.release_read.notified().await;
                }
                Ok::<_, std::io::Error>(Bytes::from_static(b"<List>"))
            });
            let rest = stream::iter([Ok(payload), Ok(Bytes::from_static(b"</List>"))]);
            use futures::StreamExt;
            Body::from_stream(first.chain(rest)).into_response()
        }
        (Method::GET, "tagging") => {
            assert_eq!(parts.uri.path(), "/bucket/a//../%E2%98%83");
            ([(header::CACHE_CONTROL, "private")], "<Tagging/>").into_response()
        }
        (Method::GET, "versions") => Body::from_stream(stream::iter([
            Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 256])),
            Ok(Bytes::from(vec![b'y'; 256])),
        ]))
        .into_response(),
        (Method::HEAD, "") => Response::builder()
            .header(header::CONTENT_LENGTH, "17")
            .header(header::ETAG, "\"metadata\"")
            .body(Body::empty())
            .unwrap(),
        (Method::GET, "versionId=one") => {
            if parts.headers.contains_key(header::IF_NONE_MATCH) {
                return (StatusCode::NOT_MODIFIED, [(header::ETAG, "\"version\"")]).into_response();
            }
            let mut reply = Response::builder().header(header::ETAG, "\"version\"");
            let content = if let Some(range) = parts.headers.get(header::RANGE) {
                assert_eq!(range, "bytes=1-2");
                reply = reply
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 1-2/3");
                "ne"
            } else {
                "one"
            };
            reply.body(Body::from(content)).unwrap()
        }
        (Method::PUT, "") => {
            *origin.value.lock().await = body.collect().await.unwrap().to_bytes();
            (StatusCode::OK, [(header::ETAG, "\"put\"")]).into_response()
        }
        (Method::POST, "uploadId=multipart") => {
            let body = Body::from_stream(stream::once(async move {
                origin.write_started.notify_one();
                origin.release_write.notified().await;
                *origin.value.lock().await = Bytes::from_static(b"multipart");
                Ok::<_, std::io::Error>(Bytes::from_static(b"<CompleteMultipartUploadResult/>"))
            }));
            body.into_response()
        }
        (method, query) => panic!("unexpected request {method} {query}"),
    }
}

#[tokio::test]
async fn signed_client_replays_s3_reads_and_fences_complete_s3_mutations() {
    use http_body_util::Empty;
    let origin = Arc::new(CacheOrigin::default());
    *origin.value.lock().await = Bytes::from_static(b"original");
    let upstream = Server::start(
        Router::new()
            .fallback(cached_operations)
            .with_state(origin.clone()),
    )
    .await;
    let (_proxy, address) = signed_proxy(&upstream, 30_000, 256).await;
    let client = signed_client(address, "frontend-secret");
    let list = |target: &'static str| {
        client.execute(
            Method::GET,
            target.parse().unwrap(),
            HeaderMap::new(),
            Empty::new(),
        )
    };
    let repeated = "/bucket?list-type=2";
    let first = list(repeated).await.unwrap();
    assert_eq!(first.headers()["x-append-cache"], "MISS");
    assert_eq!(
        first.into_body().collect().await.unwrap().to_bytes(),
        "<List>original</List>"
    );
    let hit = list(repeated).await.unwrap();
    assert!(hit.headers().contains_key(header::AGE));
    assert_eq!(
        hit.into_body().collect().await.unwrap().to_bytes(),
        "<List>original</List>"
    );

    let rejected = signed_client(address, "wrong")
        .execute(
            Method::GET,
            repeated.parse().unwrap(),
            HeaderMap::new(),
            Empty::new(),
        )
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    let mut unsigned = HeaderMap::new();
    unsigned.insert(
        "x-amz-content-sha256",
        HeaderValue::from_static("UNSIGNED-PAYLOAD"),
    );
    let denied_by_s3 = client
        .execute(
            Method::GET,
            repeated.parse().unwrap(),
            unsigned,
            Empty::new(),
        )
        .await
        .unwrap();
    assert_eq!(denied_by_s3.status(), StatusCode::FORBIDDEN);

    for cached in [false, true] {
        let head = client.head("bucket", "object").await.unwrap();
        assert_eq!(head.headers()[header::CONTENT_LENGTH], "17");
        assert_eq!(head.headers().contains_key(header::AGE), cached);
        assert!(head
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty());
    }
    for cached in [false, true] {
        let version = list("/bucket/object?versionId=one").await.unwrap();
        assert_eq!(version.headers().contains_key(header::AGE), cached);
        assert_eq!(
            version.into_body().collect().await.unwrap().to_bytes(),
            "one"
        );
    }
    let mut conditions = HeaderMap::new();
    conditions.insert(
        header::IF_NONE_MATCH,
        HeaderValue::from_static("\"version\""),
    );
    for cached in [false, true] {
        let conditional = client
            .execute(
                Method::GET,
                "/bucket/object?versionId=one".parse().unwrap(),
                conditions.clone(),
                Empty::new(),
            )
            .await
            .unwrap();
        assert_eq!(conditional.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(conditional.headers().contains_key(header::AGE), cached);
    }
    let mut ranges = HeaderMap::new();
    ranges.insert(header::RANGE, HeaderValue::from_static("bytes=1-2"));
    for cached in [false, true] {
        let range = client
            .execute(
                Method::GET,
                "/bucket/object?versionId=one".parse().unwrap(),
                ranges.clone(),
                Empty::new(),
            )
            .await
            .unwrap();
        assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 1-2/3");
        assert_eq!(range.headers().contains_key(header::AGE), cached);
        assert_eq!(range.into_body().collect().await.unwrap().to_bytes(), "ne");
    }
    let key = s3_proxy_client::object_target("bucket", "a//../☃").unwrap();
    for _ in 0..2 {
        let tags = client
            .execute(
                Method::GET,
                format!("{key}?tagging").parse().unwrap(),
                HeaderMap::new(),
                Empty::new(),
            )
            .await
            .unwrap();
        assert!(!tags.headers().contains_key(header::AGE));
        assert_eq!(
            tags.into_body().collect().await.unwrap().to_bytes(),
            "<Tagging/>"
        );
    }

    let race = "/bucket?list-type=2&prefix=race";
    origin.hold_read.store(true, Ordering::Relaxed);
    let old = list(race).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), origin.read_started.notified())
        .await
        .unwrap();
    let put = client
        .put_bytes("bucket", "object", Bytes::from_static(b"changed"))
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    origin.release_read.notify_one();
    assert_eq!(
        old.into_body().collect().await.unwrap().to_bytes(),
        "<List>original</List>"
    );
    let newer = list(race).await.unwrap();
    assert!(!newer.headers().contains_key(header::AGE));
    assert_eq!(
        newer.into_body().collect().await.unwrap().to_bytes(),
        "<List>changed</List>"
    );

    let upload = client
        .execute(
            Method::POST,
            "/bucket/object?uploadId=multipart".parse().unwrap(),
            HeaderMap::new(),
            Empty::new(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), origin.write_started.notified())
        .await
        .unwrap();
    for _ in 0..2 {
        let during = list(race).await.unwrap();
        assert!(!during.headers().contains_key(header::AGE));
        assert_eq!(
            during.into_body().collect().await.unwrap().to_bytes(),
            "<List>changed</List>"
        );
    }
    origin.release_write.notify_one();
    assert_eq!(
        upload.into_body().collect().await.unwrap().to_bytes(),
        "<CompleteMultipartUploadResult/>"
    );
    for cached in [false, true] {
        let response = list(race).await.unwrap();
        assert_eq!(response.headers().contains_key(header::AGE), cached);
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            "<List>multipart</List>"
        );
    }

    for _ in 0..2 {
        let over_budget = list("/bucket?versions").await.unwrap();
        assert!(!over_budget.headers().contains_key(header::AGE));
        assert_eq!(
            over_budget
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .len(),
            512
        );
    }
}

#[tokio::test]
async fn authenticated_replay_expires_and_request_cache_control_bypasses_it() {
    use http_body_util::Empty;
    let origin = Arc::new(CacheOrigin::default());
    *origin.value.lock().await = Bytes::from_static(b"before");
    let upstream = Server::start(
        Router::new()
            .fallback(cached_operations)
            .with_state(origin.clone()),
    )
    .await;
    let (_proxy, address) = signed_proxy(&upstream, 500, 256).await;
    let client = signed_client(address, "frontend-secret");
    let request = |headers| {
        client.execute(
            Method::GET,
            "/bucket?list-type=2".parse().unwrap(),
            headers,
            Empty::new(),
        )
    };
    let result = request(HeaderMap::new()).await.unwrap();
    assert_eq!(
        result.into_body().collect().await.unwrap().to_bytes(),
        "<List>before</List>"
    );
    *origin.value.lock().await = Bytes::from_static(b"external");
    let mut bypass = HeaderMap::new();
    bypass.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    let result = request(bypass).await.unwrap();
    assert!(!result.headers().contains_key(header::AGE));
    assert_eq!(
        result.into_body().collect().await.unwrap().to_bytes(),
        "<List>external</List>"
    );
    let result = request(HeaderMap::new()).await.unwrap();
    assert!(result.headers().contains_key(header::AGE));
    assert_eq!(
        result.into_body().collect().await.unwrap().to_bytes(),
        "<List>before</List>"
    );
    tokio::time::sleep(Duration::from_millis(510)).await;
    let result = request(HeaderMap::new()).await.unwrap();
    assert!(!result.headers().contains_key(header::AGE));
    assert_eq!(
        result.into_body().collect().await.unwrap().to_bytes(),
        "<List>external</List>"
    );
}

#[tokio::test]
async fn cacheable_put_streams_before_the_upload_finishes() {
    use futures::StreamExt;
    use tokio::sync::Notify;

    async fn receive(State(started): State<Arc<Notify>>, request: Request) -> Response {
        let mut body = request.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first, "left");
        started.notify_one();
        assert_eq!(body.collect().await.unwrap().to_bytes(), "right");
        (StatusCode::OK, [(header::ETAG, "\"uploaded\"")]).into_response()
    }

    let started = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let upstream = Server::start(Router::new().fallback(receive).with_state(started.clone())).await;
    let (_proxy, address) = signed_proxy(&upstream, 1000, 256).await;
    let client = signed_client(address, "frontend-secret");
    let final_chunk = finish.clone();
    let body = StreamBody::new(
        stream::iter([Ok::<_, std::io::Error>(Frame::data(Bytes::from_static(
            b"left",
        )))])
        .chain(stream::once(async move {
            final_chunk.notified().await;
            Ok(Frame::data(Bytes::from_static(b"right")))
        })),
    );
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("9"));
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&hex::encode(sha2::Sha256::digest(b"leftright"))).unwrap(),
    );
    use sha2::Digest;
    let response = tokio::spawn(async move {
        client
            .execute(
                Method::PUT,
                "/bucket/object".parse().unwrap(),
                headers,
                body,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    finish.notify_one();
    let result = response.await.unwrap().unwrap();
    assert_eq!(result.status(), StatusCode::OK);
}

#[derive(Default)]
struct WritebackOrigin {
    offline: AtomicBool,
    lose_reply: AtomicBool,
    commits: Mutex<Vec<Bytes>>,
}

async fn writeback_origin(
    State(origin): State<Arc<WritebackOrigin>>,
    request: Request,
) -> Response {
    if origin.offline.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "<Error><Code>SlowDown</Code></Error>",
        )
            .into_response();
    }
    let (parts, body) = request.into_parts();
    match (parts.method, parts.uri.query()) {
        (Method::GET, Some("list-type=2")) => {
            let count = origin.commits.lock().await.len();
            format!("<List>{count}</List>").into_response()
        }
        (Method::PUT, _) if parts.headers.contains_key(header::IF_NONE_MATCH) => {
            StatusCode::PRECONDITION_FAILED.into_response()
        }
        (Method::PUT, _) => {
            use sha2::{Digest, Sha256};
            let content = body.collect().await.unwrap().to_bytes();
            assert_eq!(
                parts.headers["x-amz-content-sha256"],
                hex::encode(Sha256::digest(&content))
            );
            origin.commits.lock().await.push(content);
            if origin.lose_reply.swap(false, Ordering::AcqRel) {
                let incomplete = stream::once(async {
                    Err::<Bytes, _>(std::io::Error::other("lost upstream write response"))
                });
                return Response::builder()
                    .header(header::CONTENT_LENGTH, "2")
                    .body(Body::from_stream(incomplete))
                    .unwrap();
            }
            (StatusCode::OK, [(header::ETAG, "\"upstream-etag\"")]).into_response()
        }
        (Method::GET, _) => {
            let commits = origin.commits.lock().await;
            match commits.last() {
                Some(content) => {
                    ([(header::ETAG, "\"upstream-etag\"")], content.clone()).into_response()
                }
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }
        (Method::DELETE, _) => StatusCode::NO_CONTENT.into_response(),
        (method, query) => panic!("unexpected method {method} and query {query:?}"),
    }
}

#[tokio::test]
async fn writeback_acknowledges_durably_and_restores_pending_overwrites_in_order() {
    use http_body_util::Empty;
    let origin = Arc::new(WritebackOrigin::default());
    let upstream = Server::start(
        Router::new()
            .fallback(writeback_origin)
            .with_state(origin.clone()),
    )
    .await;
    let directory = tempfile::tempdir().unwrap();
    let flags = [
        "--ssd-dir",
        directory.path().to_str().unwrap(),
        "--s3-writeback-bucket",
        "bucket",
    ];
    let (mut proxy, address) = signed_proxy_with(&upstream, 30_000, 4096, &flags).await;
    let client = signed_client(address, "frontend-secret");
    let list = |client: s3_proxy_client::Client| async move {
        client
            .execute(
                Method::GET,
                "/bucket?list-type=2".parse().unwrap(),
                HeaderMap::new(),
                Empty::new(),
            )
            .await
            .unwrap()
    };

    let warmed = list(client.clone()).await;
    assert_eq!(
        warmed.into_body().collect().await.unwrap().to_bytes(),
        "<List>0</List>"
    );
    let hit = list(client.clone()).await;
    assert!(hit.headers().contains_key(header::AGE));
    let _ = hit.into_body().collect().await.unwrap();

    origin.offline.store(true, Ordering::Release);
    let first = client
        .put_bytes("bucket", "a/b", Bytes::from_static(b"first"))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["x-append-writeback"], "pending");
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-meta-label", HeaderValue::from_static("latest"));
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
            b"newest",
        )))
        .unwrap(),
    );
    let second = client
        .execute(
            Method::PUT,
            "/bucket/a%2Fb?x-id=PutObject".parse().unwrap(),
            headers,
            http_body_util::Full::new(Bytes::from_static(b"newest")),
        )
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let etag = second.headers()[header::ETAG].clone();

    let head = client.head("bucket", "a/b").await.unwrap();
    assert_eq!(head.headers()[header::CONTENT_LENGTH], "6");
    assert_eq!(head.headers()["x-amz-meta-label"], "latest");
    assert_eq!(head.headers()[header::ETAG], etag);
    assert!(head
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());
    let range = client.get_range("bucket", "a/b", 1..4).await.unwrap();
    assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 1-3/6");
    assert_eq!(range.into_body().collect().await.unwrap().to_bytes(), "ewe");
    let wrong = signed_client(address, "wrong")
        .get("bucket", "a/b")
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::FORBIDDEN);

    let lagging = list(client.clone()).await;
    assert_eq!(lagging.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(lagging.headers()[header::RETRY_AFTER], "1");
    let remove = |client: s3_proxy_client::Client| async move {
        client
            .execute(
                Method::DELETE,
                "/bucket/a%2fb".parse().unwrap(),
                HeaderMap::new(),
                Empty::new(),
            )
            .await
            .unwrap()
            .status()
    };
    assert_eq!(
        remove(client.clone()).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(origin.commits.lock().await.is_empty());

    proxy.kill().await.unwrap();
    let (_restarted, address) = signed_proxy_with(&upstream, 30_000, 4096, &flags).await;
    let client = signed_client(address, "frontend-secret");
    let pending = client.get("bucket", "a/b").await.unwrap();
    assert_eq!(pending.headers()[header::ETAG], etag);
    assert_eq!(pending.headers()["x-append-writeback"], "pending");
    assert_eq!(
        pending.into_body().collect().await.unwrap().to_bytes(),
        "newest"
    );

    origin.offline.store(false, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let listing = list(client.clone()).await;
            if listing.status() == StatusCode::OK {
                assert_eq!(
                    listing.into_body().collect().await.unwrap().to_bytes(),
                    "<List>2</List>"
                );
                break;
            }
            assert_eq!(listing.status(), StatusCode::SERVICE_UNAVAILABLE);
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        &*origin.commits.lock().await,
        &[Bytes::from_static(b"first"), Bytes::from_static(b"newest")]
    );
    let persisted = client.get("bucket", "a/b").await.unwrap();
    assert_eq!(persisted.headers()[header::ETAG], "\"upstream-etag\"");
    assert!(!persisted.headers().contains_key("x-append-writeback"));
    assert_eq!(
        persisted.into_body().collect().await.unwrap().to_bytes(),
        "newest"
    );
    assert_eq!(remove(client).await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn writeback_validates_payloads_and_keeps_acknowledged_data_when_full() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use http_body_util::Full;
    use sha2::{Digest, Sha256};
    let origin = Arc::new(WritebackOrigin::default());
    let upstream = Server::start(
        Router::new()
            .fallback(writeback_origin)
            .with_state(origin.clone()),
    )
    .await;
    let directory = tempfile::tempdir().unwrap();
    let flags = [
        "--ssd-dir",
        directory.path().to_str().unwrap(),
        "--s3-writeback-bucket",
        "bucket",
    ];
    let (_proxy, address) = signed_proxy_with(&upstream, 0, 2048, &flags).await;
    let client = signed_client(address, "frontend-secret");

    let mut headers = HeaderMap::new();
    headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
    let conditional = client
        .execute(
            Method::PUT,
            "/bucket/conditional".parse().unwrap(),
            headers,
            Full::new(Bytes::from_static(b"check upstream")),
        )
        .await
        .unwrap();
    assert_eq!(conditional.status(), StatusCode::PRECONDITION_FAILED);

    origin.offline.store(true, Ordering::Release);
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_static(
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
    );
    let corrupt = client
        .execute(
            Method::PUT,
            "/bucket/a".parse().unwrap(),
            headers,
            Full::new(Bytes::from_static(b"corrupt")),
        )
        .await
        .unwrap();
    assert_eq!(corrupt.status(), StatusCode::BAD_REQUEST);
    let error = corrupt.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&error).contains("XAmzContentSHA256Mismatch"));

    let payload = Bytes::from(vec![b'a'; 1100]);
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_static("UNSIGNED-PAYLOAD"),
    );
    headers.insert(
        "x-amz-checksum-sha256",
        HeaderValue::from_str(&STANDARD.encode(Sha256::digest(&payload))).unwrap(),
    );
    headers.insert(
        "x-amz-sdk-checksum-algorithm",
        HeaderValue::from_static("SHA256"),
    );
    let first = client
        .execute(
            Method::PUT,
            "/bucket/a".parse().unwrap(),
            headers,
            Full::new(payload.clone()),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["x-append-writeback"], "pending");
    let full = client
        .put_bytes("bucket", "b", payload.clone())
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(full.headers()[header::RETRY_AFTER], "1");
    let preserved = client.get("bucket", "a").await.unwrap();
    assert_eq!(
        preserved.into_body().collect().await.unwrap().to_bytes(),
        payload
    );
    assert!(origin.commits.lock().await.is_empty());
}

#[tokio::test]
async fn writeback_retries_a_lost_upstream_ack_before_advancing_the_queue() {
    let origin = Arc::new(WritebackOrigin::default());
    origin.offline.store(true, Ordering::Release);
    origin.lose_reply.store(true, Ordering::Release);
    let upstream = Server::start(
        Router::new()
            .fallback(writeback_origin)
            .with_state(origin.clone()),
    )
    .await;
    let directory = tempfile::tempdir().unwrap();
    let flags = [
        "--ssd-dir",
        directory.path().to_str().unwrap(),
        "--s3-writeback-bucket",
        "bucket",
    ];
    let (_proxy, address) = signed_proxy_with(&upstream, 0, 4096, &flags).await;
    let client = signed_client(address, "frontend-secret");
    for content in [b"first".as_slice(), b"newest".as_slice()] {
        let ack = client
            .put_bytes("bucket", "x", Bytes::from_static(content))
            .await
            .unwrap();
        assert_eq!(ack.headers()["x-append-writeback"], "pending");
    }
    origin.offline.store(false, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let read = client.get("bucket", "x").await.unwrap();
            let pending = read.headers().contains_key("x-append-writeback");
            assert_eq!(
                read.into_body().collect().await.unwrap().to_bytes(),
                "newest"
            );
            if !pending {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        &*origin.commits.lock().await,
        &[
            Bytes::from_static(b"first"),
            Bytes::from_static(b"first"),
            Bytes::from_static(b"newest")
        ]
    );
}
