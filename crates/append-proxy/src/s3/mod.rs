//! Native S3 REST forwarding with bounded local payload staging.
mod auth;
mod spool;

use anyhow::{ensure, Result};
use auth::{target_uri, Signer};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version},
    response::{IntoResponse, Response},
    Router,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use object_store::aws::AmazonS3Builder;
use spool::{populate_while_reading, LocalStorage, Validator};
use std::{
    ops::Range,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

const UPSTREAM_HEADERS: Duration = Duration::from_secs(120);
const STAGE_DEADLINE: Duration = Duration::from_secs(60);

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

struct Gateway {
    upstream: Uri,
    client: Client<HttpsConnector<HttpConnector>, Body>,
    signer: Option<Signer>,
    storage: Option<Arc<LocalStorage>>,
    permits: Arc<Semaphore>,
}

pub async fn router(config: GatewayConfig) -> Result<Router> {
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
                region: config.region,
                upstream,
            })
        })
        .transpose()?;
    let storage = match config.storage {
        Some(StorageTier::Ssd(root)) => {
            let dir = root.join("s3-api-cache");
            tokio::fs::create_dir_all(&dir).await?;
            Some(LocalStorage::new(Some(dir), config.local_bytes))
        }
        Some(StorageTier::Memory) => Some(LocalStorage::new(None, config.local_bytes)),
        None => None,
    };
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_connect_timeout(Some(Duration::from_secs(5)));
    let connector = HttpsConnectorBuilder::new()
        .with_native_roots()?
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    let client = Client::builder(TokioExecutor::new())
        .retry_canceled_requests(false)
        .build(connector);
    let state = Arc::new(Gateway {
        upstream: config.upstream,
        client,
        signer,
        storage: storage.map(Arc::new),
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
    let response = gateway.forward(request).await?;
    Ok(response.map(|body| {
        Body::new(AdmittedBody {
            body,
            _permit: permit,
        })
    }))
}

struct AdmittedBody {
    body: Body,
    _permit: OwnedSemaphorePermit,
}

impl HttpBody for AdmittedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Gateway {
    async fn forward(&self, mut request: Request) -> Result<Response, GatewayError> {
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
        if let Some(signer) = &self.signer {
            signer.authenticate(&mut request)?;
        }
        let read_key = self
            .storage
            .as_ref()
            .and(plain_object(&request, Method::GET));
        let put_key = self
            .storage
            .as_ref()
            .and(plain_object(&request, Method::PUT));
        let staged = if let Some(storage) = self
            .storage
            .as_ref()
            .filter(|_| request.method() == Method::PUT)
        {
            if let Some(size) = length(request.headers()) {
                if let Some(writer) = storage.writer(size).await {
                    let input = std::mem::replace(request.body_mut(), Body::empty());
                    let body = timeout(STAGE_DEADLINE, writer.capture(input))
                        .await
                        .map_err(|_| GatewayError::Timeout)?
                        .map_err(|_| GatewayError::InvalidBody)?;
                    *request.body_mut() = body.body();
                    Some((body, size))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        let upstream_uri = target_uri(&self.upstream, request.uri())?;
        if let Some(signer) = &self.signer {
            signer
                .sign(&mut request, self.upstream.authority().unwrap().as_str())
                .await?;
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
        let response = timeout(UPSTREAM_HEADERS, self.client.request(request))
            .await
            .map_err(|_| GatewayError::Timeout)?
            .map_err(|_| GatewayError::Backend)?;
        let (mut parts, incoming) = response.into_parts();
        strip_hop_by_hop(&mut parts.headers);
        let body = Body::new(incoming);
        let Some(storage) = &self.storage else {
            return Ok(Response::from_parts(parts, body));
        };

        if parts.status == StatusCode::OK {
            if let (Some(key), Some((staged, size))) = (put_key, staged) {
                if let Some(validator) = validator(&parts.headers, size) {
                    storage.remember(key, validator, staged);
                }
            }
        }
        if let Some(key) = read_key {
            if let Some((size, range)) = validated_range(parts.status, &parts.headers) {
                if let Some(validator) = validator(&parts.headers, size) {
                    if let Some(cached) = storage.lookup(&key, &validator) {
                        // The current upstream response determines authorization,
                        // status, metadata, and representation before a hit.
                        parts
                            .headers
                            .insert("x-append-cache", HeaderValue::from_static("HIT"));
                        return Ok(Response::from_parts(parts, cached.read_range(range)));
                    }
                    if parts.status == StatusCode::OK {
                        if let Some(writer) = storage.writer(size).await {
                            parts
                                .headers
                                .insert("x-append-cache", HeaderValue::from_static("MISS"));
                            let stream = populate_while_reading(
                                storage.clone(),
                                key,
                                validator,
                                writer,
                                body,
                            );
                            return Ok(Response::from_parts(parts, stream));
                        }
                    }
                }
            }
        }
        Ok(Response::from_parts(parts, body))
    }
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
    })
}

fn plain_object(request: &Request, method: Method) -> Option<String> {
    if *request.method() != method {
        return None;
    }
    // AWS SDKs sometimes add an operation identifier to the query. Keep all
    // other query variants, including versions and subresources, transparent.
    let permitted_query = if method == Method::GET {
        "x-id=GetObject"
    } else {
        "x-id=PutObject"
    };
    if request
        .uri()
        .query()
        .is_some_and(|query| query != permitted_query)
    {
        return None;
    }
    let (bucket, key) = request.uri().path().strip_prefix('/')?.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    let headers = request.headers();
    if headers.keys().any(|name| {
        let name = name.as_str();
        name.starts_with("if-")
            || name.starts_with("x-amz-server-side-encryption-customer-")
            || matches!(
                name,
                "trailer" | "x-amz-write-offset-bytes" | "x-amz-copy-source"
            )
    }) {
        return None;
    }
    if method == Method::PUT
        && (aws_encoded(headers) || headers.contains_key("x-amz-decoded-content-length"))
    {
        return None;
    }
    let host = headers.get(header::HOST)?.to_str().ok()?;
    Some(format!("{host}\0{}", request.uri().path()))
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

enum GatewayError {
    Invalid,
    InvalidBody,
    Signature,
    Expired,
    WireSignature,
    Backend,
    Timeout,
    Busy,
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Invalid => (
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Invalid S3 request",
            ),
            Self::InvalidBody => (
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                "The request body could not be staged",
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
        };
        let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>");
        (status, [(header::CONTENT_TYPE, "application/xml")], xml).into_response()
    }
}
