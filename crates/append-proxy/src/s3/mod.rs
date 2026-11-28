//! Native S3 REST forwarding with bounded local caching.
mod auth;
mod cache;
mod spool;
mod writeback;

use anyhow::{ensure, Result};
use auth::{target_uri, Signer};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{
        header, HeaderMap, HeaderName, HeaderValue, Method, Response as HttpResponse, StatusCode,
        Uri, Version,
    },
    response::{IntoResponse, Response},
    Router,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use object_store::aws::{AmazonS3Builder, AwsCredential};
use spool::{capture_while_streaming, CachedReply, LocalStorage, Mutation, Spool, Validator};
use std::{
    ops::Range,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{oneshot, OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use writeback::{Action, Journal, Writeback};

const UPSTREAM_HEADERS: Duration = Duration::from_secs(120);

pub enum StorageTier {
    Memory,
    Ssd(PathBuf),
}

pub struct GatewayConfig {
    pub upstream: Uri,
    pub region: String,
    /// Gateway access key ID and secret key. Omit to preserve client signatures.
    pub frontend_credentials: Option<(String, String)>,
    pub storage: Option<StorageTier>,
    pub local_bytes: usize,
    pub max_inflight: usize,
    pub allow_http: bool,
}

#[derive(Default)]
pub struct GatewayOptions {
    /// Maximum age of authenticated response reuse. Zero keeps live validation.
    pub cache_ttl: Duration,
    /// Exclusively managed, unversioned bucket for durable PutObject writeback.
    pub writeback_bucket: Option<String>,
}

#[derive(Clone)]
struct Upstream {
    origin: Uri,
    client: Client<HttpsConnector<HttpConnector>, Body>,
    signer: Option<Arc<Signer>>,
}

struct Gateway {
    upstream: Upstream,
    storage: Option<Arc<LocalStorage>>,
    cache_ttl: Duration,
    writeback: Option<Writeback>,
    permits: Arc<Semaphore>,
}

pub async fn router(config: GatewayConfig) -> Result<Router> {
    router_with_cache(config, Duration::ZERO).await
}

/// Enable bounded response reuse for a single gateway signing principal.
/// A zero TTL still allows object data reuse after a live upstream response.
pub async fn router_with_cache(config: GatewayConfig, cache_ttl: Duration) -> Result<Router> {
    router_with_options(
        config,
        GatewayOptions {
            cache_ttl,
            ..GatewayOptions::default()
        },
    )
    .await
}

pub async fn router_with_options(config: GatewayConfig, options: GatewayOptions) -> Result<Router> {
    let origin = &config.upstream;
    ensure!(
        (origin.scheme_str() == Some("https")
            || (config.allow_http && origin.scheme_str() == Some("http")))
            && origin.host().is_some()
            && origin.path() == "/"
            && origin.query().is_none()
            && origin
                .authority()
                .is_some_and(|authority| !authority.as_str().contains('@')),
        "S3 API upstream must be an HTTPS origin, or an HTTP origin with --allow-http"
    );
    ensure!(
        (1..=1024).contains(&config.max_inflight),
        "max-inflight must be 1–1024"
    );
    if config.storage.is_some() {
        ensure!(
            (1..=512 * 1024 * 1024).contains(&config.local_bytes),
            "local-state-bytes for the S3 API must be between 1 byte and 512 MiB"
        );
    }
    ensure!(
        options.cache_ttl.is_zero()
            || (config.frontend_credentials.is_some() && config.storage.is_some()),
        "a positive S3 cache TTL requires gateway credentials and a local storage tier"
    );
    ensure!(
        options.writeback_bucket.is_none()
            || (config.frontend_credentials.is_some()
                && matches!(&config.storage, Some(StorageTier::Ssd(_)))),
        "S3 writeback requires gateway credentials and --ssd-dir"
    );
    let signer = config
        .frontend_credentials
        .map(|(access_key, secret_key)| -> Result<_> {
            ensure!(
                !access_key.is_empty() && !secret_key.is_empty(),
                "both S3 API gateway credentials must be nonempty"
            );
            ensure!(
                !config.region.is_empty()
                    && config
                        .region
                        .bytes()
                        .all(|byte| byte == b'-' || byte.is_ascii_alphanumeric()),
                "invalid S3 API region"
            );
            // Reuse the AWS credentials provider used by the append archive.
            let upstream = AmazonS3Builder::from_env()
                .with_bucket_name("s3-api-credentials")
                .with_region(&config.region)
                .build()?
                .credentials()
                .clone();
            Ok(Signer {
                access_key,
                secret_key,
                region: config.region.clone(),
                upstream,
            })
        })
        .transpose()?;
    let (storage, journal) = match config.storage {
        Some(StorageTier::Ssd(root)) => {
            let dir = root.join("s3-api-cache");
            let storage = Arc::new(LocalStorage::new(Some(dir.clone()), config.local_bytes));
            let queue = root.join(writeback::DIRECTORY);
            let journal = if let Some(bucket) = options.writeback_bucket {
                Some(
                    Journal::open(
                        queue,
                        bucket,
                        &config.upstream,
                        &config.region,
                        storage.clone(),
                        config.local_bytes,
                    )
                    .await?,
                )
            } else {
                writeback::require_empty(queue).await?;
                None
            };
            tokio::fs::create_dir_all(&dir).await?;
            (Some(storage), journal)
        }
        Some(StorageTier::Memory) => (
            Some(Arc::new(LocalStorage::new(None, config.local_bytes))),
            None,
        ),
        None => (None, None),
    };
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(Some(Duration::from_secs(5)));
    let connector = HttpsConnectorBuilder::new()
        .with_native_roots()?
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    let client = Client::builder(TokioExecutor::new())
        .retry_canceled_requests(false)
        .build(connector);
    let upstream = Upstream {
        origin: config.upstream,
        client,
        signer: signer.map(Arc::new),
    };
    let state = Arc::new(Gateway {
        writeback: journal.map(|journal| Writeback::start(journal, upstream.clone())),
        upstream,
        storage,
        cache_ttl: options.cache_ttl,
        permits: Arc::new(Semaphore::new(config.max_inflight)),
    });
    // Every path and query goes through this handler, including API operations
    // that the gateway does not interpret for caching.
    Ok(Router::new().fallback(handle).with_state(state))
}

async fn handle(
    State(gateway): State<Arc<Gateway>>,
    request: Request,
) -> Result<Response, GatewayError> {
    let permit = gateway
        .permits
        .clone()
        .try_acquire_owned()
        .map_err(|_| GatewayError::Busy)?;
    let (response, forwarding) = gateway.forward(request).await?;
    Ok(response.map(|body| {
        let forwarding = forwarding.filter(|_| !body.is_end_stream());
        Body::new(AdmittedBody {
            body,
            _permit: permit,
            forwarding,
        })
    }))
}

struct ForwardGuard {
    _mutation: Option<Mutation>,
    _ordered: Option<OwnedRwLockReadGuard<()>>,
}

struct AdmittedBody {
    body: Body,
    _permit: OwnedSemaphorePermit,
    forwarding: Option<ForwardGuard>,
}

impl HttpBody for AdmittedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if matches!(frame, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream() {
            self.forwarding.take();
        }
        frame
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Gateway {
    async fn forward(
        &self,
        mut request: Request,
    ) -> Result<(Response, Option<ForwardGuard>), GatewayError> {
        if matches!(*request.method(), Method::CONNECT | Method::TRACE) {
            return Err(GatewayError::Invalid);
        }
        if !request.headers().contains_key(header::HOST) {
            if let Some(authority) = request.uri().authority() {
                let host =
                    HeaderValue::from_str(authority.as_str()).map_err(|_| GatewayError::Invalid)?;
                request.headers_mut().insert(header::HOST, host);
            }
        }
        let accepts_trailers = request.headers().get_all(header::TE).iter().any(|value| {
            value.to_str().is_ok_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("trailers"))
            })
        });
        strip_hop_by_hop(request.headers_mut());
        if let Some(signer) = &self.upstream.signer {
            signer.authenticate(&mut request)?;
        }
        let ordered = if let Some(writeback) = &self.writeback {
            match writeback.route(&mut request, accepts_trailers).await? {
                Action::Reply(response) => return Ok((response, None)),
                Action::Forward(ordered) => ordered,
            }
        } else {
            None
        };
        let credentials = self.upstream.credentials().await?;
        let storage = self.storage.as_ref();
        let method = request.method().clone();
        let read = if !self.cache_ttl.is_zero() && cache::can_replay(&request, accepts_trailers) {
            let (storage, credentials) = storage.zip(credentials.as_ref()).unwrap();
            match storage.begin_read(cache::reply_key(&request, credentials)) {
                Some((_, Some(hit))) => {
                    let body = hit.body.read_range(hit.range);
                    return Ok((hit.metadata.serve(body), None));
                }
                Some((read, None)) => Some(read),
                None => None,
            }
        } else {
            None
        };
        let read_key = storage
            .filter(|_| !accepts_trailers)
            .and_then(|_| object_key(&request, Method::GET));
        let upload =
            match storage.and_then(|storage| Some((storage, object_key(&request, Method::PUT)?))) {
                Some((storage, key)) => prepare_upload(storage, key, &mut request).await,
                None => None,
            };

        // Other methods can change data, listings, or authorization. Fence
        // them from the moment they are sent until the response body ends.
        let mutation = storage
            .filter(|_| !self.cache_ttl.is_zero() && !cache::is_read(&method))
            .map(|storage| storage.begin_mutation());
        let forwarding = (mutation.is_some() || ordered.is_some()).then_some(ForwardGuard {
            _mutation: mutation,
            _ordered: ordered,
        });
        let response = self
            .upstream
            .send(request, credentials.as_deref(), accepts_trailers)
            .await?;
        let (mut parts, incoming) = response.into_parts();
        strip_hop_by_hop(&mut parts.headers);
        let body = Body::new(incoming);
        let Some(storage) = storage else {
            return Ok((Response::from_parts(parts, body), forwarding));
        };

        if let (StatusCode::OK, Some(upload)) = (parts.status, upload) {
            upload.remember(storage, &parts.headers);
        }
        let replay = read.and_then(|read| {
            let metadata =
                cache::Reply::new(parts.status, &parts.headers, read.started, self.cache_ttl)?;
            Some((read, metadata))
        });
        let object = read_key
            .zip(validated_range(parts.status, &parts.headers))
            .and_then(|(key, (size, range))| Some((key, validator(&parts.headers, size)?, range)));
        if let Some((key, validator, range)) = &object {
            if let Some(cached) = storage.lookup(*key, validator) {
                if let Some((read, metadata)) = replay {
                    storage.remember_reply(
                        read,
                        CachedReply {
                            metadata,
                            body: cached.clone(),
                            range: range.clone(),
                        },
                    );
                }
                parts
                    .headers
                    .insert("x-append-cache", HeaderValue::from_static("HIT"));
                return Ok((
                    Response::from_parts(parts, cached.read_range(range.clone())),
                    forwarding,
                ));
            }
        }
        let object = object
            .filter(|_| parts.status == StatusCode::OK)
            .map(|(key, validator, _)| (key, validator));
        if replay.is_none() && object.is_none() {
            return Ok((Response::from_parts(parts, body), forwarding));
        }
        let expected = if method == Method::HEAD
            || matches!(
                parts.status,
                StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
            ) {
            Some(0)
        } else {
            length(&parts.headers)
        };
        let Some(writer) = storage.writer(expected).await else {
            return Ok((Response::from_parts(parts, body), forwarding));
        };
        let storage = storage.clone();
        let complete = move |captured: Arc<Spool>| {
            if let Some((key, validator)) = object {
                storage.remember(key, validator, captured.clone());
            }
            if let Some((read, metadata)) = replay {
                storage.remember_reply(
                    read,
                    CachedReply {
                        metadata,
                        range: 0..captured.len(),
                        body: captured,
                    },
                );
            }
        };
        let body = if body.is_end_stream() {
            if let Ok(captured) = writer.finish().await {
                complete(captured);
            }
            body
        } else {
            capture_while_streaming(writer, body, complete)
        };
        parts
            .headers
            .insert("x-append-cache", HeaderValue::from_static("MISS"));
        Ok((Response::from_parts(parts, body), forwarding))
    }
}

impl Upstream {
    async fn credentials(&self) -> Result<Option<Arc<AwsCredential>>, GatewayError> {
        match self.signer.as_ref() {
            Some(signer) => signer.credentials().await.map(Some),
            None => Ok(None),
        }
    }

    async fn send(
        &self,
        mut request: Request,
        credential: Option<&AwsCredential>,
        accepts_trailers: bool,
    ) -> Result<HttpResponse<Incoming>, GatewayError> {
        let upstream_uri = target_uri(&self.origin, request.uri())?;
        if let Some((signer, credential)) = self.signer.as_ref().zip(credential) {
            signer.sign(
                &mut request,
                self.origin.authority().unwrap().as_str(),
                credential,
            )?;
        }
        if accepts_trailers {
            request
                .headers_mut()
                .insert(header::TE, HeaderValue::from_static("trailers"));
            request
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("TE"));
        }
        *request.uri_mut() = upstream_uri;
        *request.version_mut() = Version::HTTP_11;
        timeout(UPSTREAM_HEADERS, self.client.request(request))
            .await
            .map_err(|_| GatewayError::Timeout)?
            .map_err(|_| GatewayError::Backend)
    }
}

struct Upload {
    key: cache::Key,
    encoding: Vec<HeaderValue>,
    captured: oneshot::Receiver<Arc<Spool>>,
}

impl Upload {
    fn remember(mut self, storage: &LocalStorage, headers: &HeaderMap) {
        if let Ok(body) = self.captured.try_recv() {
            if let Some(mut validator) = validator(headers, body.len()) {
                validator.encoding = self.encoding;
                storage.remember(self.key, validator, body);
            }
        }
    }
}

async fn prepare_upload(
    storage: &Arc<LocalStorage>,
    key: cache::Key,
    request: &mut Request,
) -> Option<Upload> {
    let size = length(request.headers())?;
    let writer = storage.writer(Some(size)).await?;
    let (send, captured) = oneshot::channel();
    let encoding = request
        .headers()
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .cloned()
        .collect();
    if request.body().is_end_stream() {
        send.send(writer.finish().await.ok()?).ok()?;
    } else {
        let body = std::mem::replace(request.body_mut(), Body::empty());
        *request.body_mut() = capture_while_streaming(writer, body, move |captured| {
            let _ = send.send(captured);
        });
    }
    Some(Upload {
        key,
        encoding,
        captured,
    })
}

fn length(headers: &HeaderMap) -> Option<usize> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn validated_range(status: StatusCode, headers: &HeaderMap) -> Option<(usize, Range<usize>)> {
    let size = length(headers)?;
    if status == StatusCode::OK {
        return Some((size, 0..size));
    }
    if status != StatusCode::PARTIAL_CONTENT {
        return None;
    }
    let range = headers
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes ")?;
    let (range, total) = range.split_once('/')?;
    let limit: usize = total.parse().ok()?;
    let (start, end) = range.split_once('-')?;
    let start: usize = start.parse().ok()?;
    let end = end.parse::<usize>().ok()?.checked_add(1)?;
    (start < end && end <= limit && end - start == size).then_some((limit, start..end))
}

fn validator(headers: &HeaderMap, length: usize) -> Option<Validator> {
    if aws_encoded(headers)
        || headers.contains_key("x-amz-trailer")
        || headers.contains_key(header::TRAILER)
    {
        return None;
    }
    let value = |name: &str| headers.get(name)?.to_str().ok().map(str::to_owned);
    let etag = value("etag")?;
    if !etag.starts_with('"') || !etag.ends_with('"') || etag.len() <= 2 {
        return None;
    }
    Some(Validator {
        etag,
        version: value("x-amz-version-id"),
        length,
        checksums: headers
            .iter()
            .filter_map(|(name, value)| {
                name.as_str()
                    .starts_with("x-amz-checksum-")
                    .then(|| Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned())))?
            })
            .collect(),
        last_modified: value("last-modified"),
        encoding: headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .cloned()
            .collect(),
    })
}

fn object_key(request: &Request, method: Method) -> Option<cache::Key> {
    if *request.method() != method {
        return None;
    }
    let (bucket, key) = request.uri().path().strip_prefix('/')?.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    let mut version = "";
    if let Some(query) = request.uri().query() {
        let operation = if method == Method::GET {
            "x-id=GetObject"
        } else {
            "x-id=PutObject"
        };
        let mut found_operation = false;
        for part in query.split('&') {
            if part == operation && !found_operation {
                found_operation = true;
            } else if method == Method::GET && part.starts_with("versionId=") && version.is_empty()
            {
                version = part;
            } else {
                return None;
            }
        }
    }
    let headers = request.headers();
    if headers.keys().any(|name| {
        let name = name.as_str();
        name.starts_with("x-amz-server-side-encryption-customer-")
            || matches!(
                name,
                "trailer" | "x-amz-trailer" | "x-amz-write-offset-bytes" | "x-amz-copy-source"
            )
    }) {
        return None;
    }
    if method == Method::PUT
        && (aws_encoded(headers) || headers.contains_key("x-amz-decoded-content-length"))
    {
        return None;
    }
    cache::object_key(request, version)
}

fn aws_encoded(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|value| {
            value.to_str().is_ok_and(|encodings| {
                encodings
                    .split(',')
                    .any(|encoding| encoding.trim().eq_ignore_ascii_case("aws-chunked"))
            })
        })
}

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let connection: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in connection {
        headers.remove(name);
    }
    // Keep Trailer declarations. Hyper handles the actual transport framing
    // and forwards validated trailer frames from the body.
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

#[derive(Debug)]
enum GatewayError {
    Invalid,
    Signature,
    Expired,
    WireSignature,
    Backend,
    Timeout,
    Busy,
    Pending,
    Journal,
    Incomplete,
    Digest,
    Range(usize),
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Invalid => (
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Invalid S3 request",
            ),
            Self::Signature => (
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                "The gateway could not verify the signature",
            ),
            Self::Expired => (
                StatusCode::FORBIDDEN,
                "RequestTimeTooSkewed",
                "The signature is outside its validity window",
            ),
            Self::WireSignature => (
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "This signing format requires signature-preserving mode",
            ),
            Self::Backend => (
                StatusCode::BAD_GATEWAY,
                "InternalError",
                "The S3 upstream could not complete the request",
            ),
            Self::Timeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "RequestTimeout",
                "The request timed out",
            ),
            Self::Busy => (
                StatusCode::SERVICE_UNAVAILABLE,
                "SlowDown",
                "Too many active requests",
            ),
            Self::Pending => (
                StatusCode::SERVICE_UNAVAILABLE,
                "SlowDown",
                "The S3 writeback queue is busy or has pending uploads. Retry the request",
            ),
            Self::Journal => (
                StatusCode::SERVICE_UNAVAILABLE,
                "InternalError",
                "The S3 writeback journal could not complete the request",
            ),
            Self::Incomplete => (
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                "Writeback requires a complete upload of the declared length",
            ),
            Self::Digest => (
                StatusCode::BAD_REQUEST,
                "XAmzContentSHA256Mismatch",
                "The uploaded bytes do not match the supplied SHA-256",
            ),
            Self::Range(_) => (
                StatusCode::RANGE_NOT_SATISFIABLE,
                "InvalidRange",
                "The requested byte range cannot be satisfied",
            ),
        };
        let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>");
        let mut response =
            (status, [(header::CONTENT_TYPE, "application/xml")], xml).into_response();
        match self {
            Self::Pending => {
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            }
            Self::Range(length) => {
                let value =
                    HeaderValue::from_str(&format!("bytes */{length}")).expect("numeric range");
                response.headers_mut().insert(header::CONTENT_RANGE, value);
            }
            _ => {}
        }
        response
    }
}
