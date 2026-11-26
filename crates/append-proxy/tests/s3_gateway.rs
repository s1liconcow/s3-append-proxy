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
