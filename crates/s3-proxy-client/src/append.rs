//! Pooled client for the append service's bearer-authenticated object API.

pub use append_core::Receipt;
use append_core::{validate_object_key, validate_request_id};
use bytes::Bytes;
use http::{header, uri::PathAndQuery, HeaderMap, HeaderName, HeaderValue, Request, Response, Uri};
pub use http::{Method, StatusCode};
use http_body_util::{BodyExt, Either, Full, Limited};
use hyper::body::Incoming;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use std::{future::Future, ops::Range, pin::Pin, sync::Arc, time::Duration};
use thiserror::Error;
use tokio::time::timeout;

use crate::{endpoint_host, new_transport, request, RequestBody, Transport, QUERY_ESCAPE};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct AppendReply {
    pub receipt: Receipt,
    pub replayed: bool,
    /// The parties of writers whose offset was refused shortly before. Only for
    /// [`AppendClient::append_from`], and only if the service tells.
    #[serde(default)]
    pub refused: Vec<String>,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Http(#[from] crate::Error),
    #[error("invalid append bearer token")]
    Token,
    #[error("append object key must be 1–1024 bytes and contain no control characters")]
    Key,
    #[error("append requires a nonempty payload and a valid idempotency key")]
    Intent,
    #[error("append object byte range must be nonempty and fit in memory")]
    Range,
    #[error("append service returned {0}")]
    Status(StatusCode),
    #[error("unexpected or incomplete append service response")]
    Response,
    #[error("append request timed out")]
    Timeout,
    #[error("could not complete the append HTTP request")]
    Transport(#[source] hyper_util::client::legacy::Error),
}

pub struct AppendClientBuilder {
    endpoint: Uri,
    bearer: Option<String>,
    allow_http: bool,
    timeout: Duration,
}

impl AppendClientBuilder {
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer = Some(token.into());
        self
    }

    pub fn allow_http(mut self, allow: bool) -> Self {
        self.allow_http = allow;
        self
    }

    /// Deadline for the complete request, including the response body.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = duration;
        self
    }

    pub fn build(self) -> Result<AppendClient, Error> {
        let http = Box::new(new_transport()?);
        self.build_on(Route::Http(http))
    }

    /// Use an append service in this process instead of the endpoint.
    pub fn build_local(self, service: Arc<dyn LocalService>) -> Result<AppendClient, Error> {
        self.build_on(Route::Local(service))
    }

    fn build_on(self, route: Route) -> Result<AppendClient, Error> {
        endpoint_host(&self.endpoint, self.allow_http)?;
        let authorization = self
            .bearer
            .map(|token| {
                if token.is_empty() {
                    return Err(Error::Token);
                }
                let mut header =
                    HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Token)?;
                header.set_sensitive(true);
                Ok(header)
            })
            .transpose()?;
        Ok(AppendClient {
            config: Arc::new(Config {
                endpoint: self.endpoint,
                authorization,
                allow_http: self.allow_http,
                timeout: self.timeout,
            }),
            route,
        })
    }
}

struct Config {
    endpoint: Uri,
    authorization: Option<HeaderValue>,
    allow_http: bool,
    timeout: Duration,
}

type ResponseBody = Either<Incoming, Full<Bytes>>;

pub type LocalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// An append service in the process of its client.
pub trait LocalService: Send + Sync {
    /// Answer a request to its HTTP interface.
    fn request(
        &self,
        request: Request<RequestBody>,
    ) -> LocalFuture<'static, Result<Response<Bytes>, Error>>;

    /// Whether the methods below can serve this object. They do the same as
    /// the HTTP requests, without the cost of building and parsing messages.
    fn serves(&self, key: &str) -> bool;

    fn append<'a>(
        &'a self,
        key: &'a str,
        request_id: &'a str,
        payload: Bytes,
        expected_offset: Option<u64>,
    ) -> LocalFuture<'a, Result<AppendReply, StatusCode>>;

    fn length<'a>(&'a self, key: &'a str) -> LocalFuture<'a, Result<u64, StatusCode>>;

    /// Return this range, or less if the object ends within it.
    fn read<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalFuture<'a, Result<Bytes, StatusCode>>;
}

#[derive(Clone)]
enum Route {
    Http(Box<Transport>),
    Local(Arc<dyn LocalService>),
}

/// Clone the client to reuse its connection pool.
#[derive(Clone)]
pub struct AppendClient {
    config: Arc<Config>,
    route: Route,
}

impl AppendClient {
    pub fn builder(endpoint: Uri) -> AppendClientBuilder {
        AppendClientBuilder {
            endpoint,
            bearer: None,
            allow_http: false,
            timeout: Duration::from_secs(30),
        }
    }

    /// A client for another service that takes the same token. Unencrypted requests to
    /// it are allowed if they were to this one, or by `allow_http`.
    pub fn at(&self, endpoint: Uri, allow_http: bool) -> Result<AppendClient, Error> {
        let allow_http = allow_http || self.config.allow_http;
        endpoint_host(&endpoint, allow_http)?;
        Ok(AppendClient {
            config: Arc::new(Config {
                endpoint,
                authorization: self.config.authorization.clone(),
                allow_http,
                timeout: self.config.timeout,
            }),
            route: Route::Http(Box::new(new_transport()?)),
        })
    }

    /// The same client without its token.
    pub fn anonymous(self) -> Self {
        let config = Config {
            endpoint: self.config.endpoint.clone(),
            authorization: None,
            allow_http: self.config.allow_http,
            timeout: self.config.timeout,
        };
        let config = Arc::new(config);
        Self { config, ..self }
    }

    /// Send any request, and read a response of up to `limit` bytes whatever its status.
    pub async fn call(
        &self,
        method: Method,
        target: &str,
        body: Bytes,
        limit: usize,
    ) -> Result<(StatusCode, Bytes), Error> {
        let target = target.parse().map_err(|_| Error::Key)?;
        timeout(self.config.timeout, async {
            let response = self.send(method, target, HeaderMap::new(), body).await?;
            let status = response.status();
            Ok((status, response_bytes(response, limit).await?))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Append bytes, optionally requiring the object's current length to match
    /// `expected_offset`. After an ambiguous failure, retry with the original
    /// request ID, offset, and bytes to recover the original receipt.
    pub async fn append(
        &self,
        key: &str,
        request_id: &str,
        payload: Bytes,
        expected_offset: Option<u64>,
    ) -> Result<AppendReply, Error> {
        self.append_from(key, request_id, payload, expected_offset, None)
            .await
    }

    /// Like `append`, and tell the service of which party this writer is. If its offset is
    /// refused, the next writer that names a party learns of it.
    pub async fn append_from(
        &self,
        key: &str,
        request_id: &str,
        payload: Bytes,
        expected_offset: Option<u64>,
        party: Option<&str>,
    ) -> Result<AppendReply, Error> {
        validate_request_id(request_id).map_err(|_| Error::Intent)?;
        if payload.is_empty() {
            return Err(Error::Intent);
        }
        let target = object_target(key)?;
        let length = payload.len() as u64;
        let valid = |receipt: &Receipt| {
            receipt.request_id == request_id
                && receipt.length == length
                && expected_offset.is_none_or(|offset| receipt.offset == offset)
                && receipt.offset.checked_add(length) == Some(receipt.total_length)
                && receipt.generation != 0
        };
        if let Some(service) = self.local(key) {
            let reply = service.append(key, request_id, payload, expected_offset);
            let reply = self.finish(reply).await?;
            return if valid(&reply.receipt) {
                Ok(reply)
            } else {
                Err(Error::Response)
            };
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "idempotency-key",
            HeaderValue::from_str(request_id).map_err(|_| Error::Intent)?,
        );
        if let Some(offset) = expected_offset {
            headers.insert("append-offset", offset.into());
        }
        if let Some(party) = party {
            let party = HeaderValue::from_str(party).map_err(|_| Error::Intent)?;
            headers.insert("append-party", party);
        }
        timeout(self.config.timeout, async {
            let response = self.send(Method::POST, target, headers, payload).await?;
            let status = response.status();
            if !matches!(status, StatusCode::OK | StatusCode::CREATED) {
                return Err(Error::Status(status));
            }
            let bytes = response_bytes(response, 8192).await?;
            let reply: AppendReply = serde_json::from_slice(&bytes).map_err(|_| Error::Response)?;
            if !valid(&reply.receipt) || reply.replayed != (status == StatusCode::OK) {
                return Err(Error::Response);
            }
            Ok(reply)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Wait for a service in this process as long as for one elsewhere.
    async fn finish<T>(&self, reply: LocalFuture<'_, Result<T, StatusCode>>) -> Result<T, Error> {
        timeout(self.config.timeout, reply)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Status)
    }

    pub fn endpoint(&self) -> &Uri {
        &self.config.endpoint
    }

    /// Whether the service runs in this process.
    pub fn is_local(&self) -> bool {
        matches!(self.route, Route::Local(_))
    }

    /// The service in this process, if it can serve this object directly.
    fn local(&self, key: &str) -> Option<&dyn LocalService> {
        match &self.route {
            Route::Local(service) if service.serves(key) => Some(&**service),
            _ => None,
        }
    }

    async fn head(&self, key: &str, headers: HeaderMap) -> Result<Response<ResponseBody>, Error> {
        timeout(
            self.config.timeout,
            self.send(Method::HEAD, object_target(key)?, headers, Bytes::new()),
        )
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Return the current length, or `None` for an absent object.
    pub async fn length(&self, key: &str) -> Result<Option<u64>, Error> {
        if let Some(service) = self.local(key) {
            return match self.finish(service.length(key)).await {
                Ok(length) => Ok(Some(length)),
                Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(None),
                Err(error) => Err(error),
            };
        }
        let response = self.head(key, without_validator()).await?;
        match response.status() {
            StatusCode::OK => response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok()?.parse().ok())
                .map(Some)
                .ok_or(Error::Response),
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::Status(status)),
        }
    }

    /// Return the current object validator used for conditional retirement.
    pub async fn validator(&self, key: &str) -> Result<String, Error> {
        let response = self.head(key, HeaderMap::new()).await?;
        if response.status() != StatusCode::OK {
            return Err(Error::Status(response.status()));
        }
        response
            .headers()
            .get(header::ETAG)
            .and_then(|h| h.to_str().ok())
            .map(str::to_owned)
            .ok_or(Error::Response)
    }

    /// Permanently retire this version on a maintenance-enabled append service.
    pub async fn retire(&self, key: &str, validator: Option<&str>) -> Result<(), Error> {
        let mut headers = HeaderMap::new();
        if let Some(tag) = validator {
            headers.insert(
                header::IF_MATCH,
                HeaderValue::from_str(tag).map_err(|_| Error::Response)?,
            );
        } else {
            headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        let response = timeout(
            self.config.timeout,
            self.send(Method::DELETE, object_target(key)?, headers, Bytes::new()),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        match response.status() {
            StatusCode::NO_CONTENT | StatusCode::GONE => Ok(()),
            status => Err(Error::Status(status)),
        }
    }

    /// Read the exact byte range from a pinned snapshot. The end is exclusive.
    pub async fn read_range(&self, key: &str, range: Range<u64>) -> Result<Bytes, Error> {
        if range.is_empty() {
            return Err(Error::Range);
        }
        let size = usize::try_from(range.end - range.start).map_err(|_| Error::Range)?;
        let target = object_target(key)?;
        if let Some(service) = self.local(key) {
            let bytes = self.finish(service.read(key, range)).await?;
            return if bytes.len() == size {
                Ok(bytes)
            } else {
                Err(Error::Response)
            };
        }
        let mut headers = without_validator();
        let bounds = format!("{}-{}", range.start, range.end - 1);
        headers.insert(
            header::RANGE,
            HeaderValue::from_str(&format!("bytes={bounds}")).expect("numeric range"),
        );
        timeout(self.config.timeout, async {
            let response = self
                .send(Method::GET, target, headers, Bytes::new())
                .await?;
            if response.status() != StatusCode::PARTIAL_CONTENT {
                return Err(Error::Status(response.status()));
            }
            let content_range = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("bytes "))
                .and_then(|value| value.split_once('/'));
            let Some((returned_bounds, total)) = content_range else {
                return Err(Error::Response);
            };
            if returned_bounds != bounds
                || !total.parse::<u64>().is_ok_and(|total| total >= range.end)
            {
                return Err(Error::Response);
            }
            let bytes = response_bytes(response, size).await?;
            if bytes.len() != size {
                return Err(Error::Response);
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Read up to `limit` bytes from an offset on, and return them with the length of the
    /// object. There are none at its end. Returns `None` for an absent object.
    pub async fn read_from(
        &self,
        key: &str,
        start: u64,
        limit: usize,
    ) -> Result<Option<(Bytes, u64)>, Error> {
        let end = start.checked_add(limit as u64).ok_or(Error::Range)?;
        if start == end {
            return Err(Error::Range);
        }
        if self.is_local() {
            let Some(length) = self.length(key).await? else {
                return Ok(None);
            };
            let end = end.min(length);
            if start >= end {
                return Ok(Some((Bytes::new(), length)));
            }
            return Ok(Some((self.read_range(key, start..end).await?, length)));
        }
        let target = object_target(key)?;
        let mut headers = without_validator();
        headers.insert(
            header::RANGE,
            HeaderValue::from_str(&format!("bytes={start}-{}", end - 1)).expect("numeric range"),
        );
        timeout(self.config.timeout, async {
            let response = self
                .send(Method::GET, target, headers, Bytes::new())
                .await?;
            let status = response.status();
            if status == StatusCode::NOT_FOUND {
                // An answer that was read to its end leaves the connection to the next.
                let _ = response_bytes(response, 4096).await;
                return Ok(None);
            }
            let content_range = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok()?.strip_prefix("bytes "))
                .and_then(|value| value.split_once('/'));
            let content_range = content_range.map(|(range, total)| (range.to_owned(), total));
            let total = content_range
                .as_ref()
                .and_then(|(_, total)| total.parse::<u64>().ok());
            match status {
                StatusCode::RANGE_NOT_SATISFIABLE => {
                    let _ = response_bytes(response, 4096).await;
                    let total = total.filter(|total| *total <= start);
                    Ok(Some((Bytes::new(), total.ok_or(Error::Response)?)))
                }
                StatusCode::PARTIAL_CONTENT => {
                    let total = total.filter(|total| *total > start);
                    let total = total.ok_or(Error::Response)?;
                    let end = end.min(total);
                    let expected = format!("{start}-{}", end - 1);
                    if content_range.is_none_or(|(range, _)| range != expected) {
                        return Err(Error::Response);
                    }
                    let bytes = response_bytes(response, limit).await?;
                    if bytes.len() as u64 != end - start {
                        return Err(Error::Response);
                    }
                    Ok(Some((bytes, total)))
                }
                status => Err(Error::Status(status)),
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn send(
        &self,
        method: Method,
        target: PathAndQuery,
        mut headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response<ResponseBody>, Error> {
        if let Some(authorization) = &self.config.authorization {
            headers.insert(header::AUTHORIZATION, authorization.clone());
        }
        let request = request(
            &self.config.endpoint,
            method,
            target,
            headers,
            Full::new(body),
        )?;
        match &self.route {
            Route::Http(http) => {
                let response = http.request(request).await.map_err(Error::Transport)?;
                Ok(response.map(Either::Left))
            }
            Route::Local(service) => {
                let response = service.request(request).await?;
                Ok(response.map(|body| Either::Right(body.into())))
            }
        }
    }
}

/// Computing an ETag that nobody reads can take longer than the request.
fn without_validator() -> HeaderMap {
    HeaderMap::from_iter([(
        HeaderName::from_static("prefer"),
        HeaderValue::from_static("return=minimal"),
    )])
}

fn object_target(key: &str) -> Result<PathAndQuery, Error> {
    validate_object_key(key).map_err(|_| Error::Key)?;
    format!("/v1/objects/{}", utf8_percent_encode(key, QUERY_ESCAPE))
        .parse()
        .map_err(|_| Error::Key)
}

async fn response_bytes(response: Response<ResponseBody>, limit: usize) -> Result<Bytes, Error> {
    Ok(Limited::new(response.into_body(), limit)
        .collect()
        .await
        .map_err(|_| Error::Response)?
        .to_bytes())
}
