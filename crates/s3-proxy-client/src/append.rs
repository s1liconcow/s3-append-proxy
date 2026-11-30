//! Pooled client for the append service's bearer-authenticated object API.

pub use append_core::Receipt;
use append_core::{validate_object_key, validate_request_id};
use bytes::Bytes;
use http::{header, uri::PathAndQuery, HeaderMap, HeaderValue, Method, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use std::{ops::Range, sync::Arc, time::Duration};
use thiserror::Error;
use tokio::time::timeout;

use crate::{endpoint_host, new_transport, request, Transport, QUERY_ESCAPE};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct AppendReply {
    pub receipt: Receipt,
    pub replayed: bool,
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
                timeout: self.timeout,
            }),
            http: new_transport()?,
        })
    }
}

struct Config {
    endpoint: Uri,
    authorization: Option<HeaderValue>,
    timeout: Duration,
}

/// Clone the client to reuse its connection pool.
#[derive(Clone)]
pub struct AppendClient {
    config: Arc<Config>,
    http: Transport,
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
        validate_request_id(request_id).map_err(|_| Error::Intent)?;
        if payload.is_empty() {
            return Err(Error::Intent);
        }
        let target = object_target(key)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "idempotency-key",
            HeaderValue::from_str(request_id).map_err(|_| Error::Intent)?,
        );
        if let Some(offset) = expected_offset {
            headers.insert("append-offset", offset.into());
        }
        let length = payload.len() as u64;
        timeout(self.config.timeout, async {
            let response = self.send(Method::POST, target, headers, payload).await?;
            let status = response.status();
            if !matches!(status, StatusCode::OK | StatusCode::CREATED) {
                return Err(Error::Status(status));
            }
            let bytes = response_bytes(response, 8192).await?;
            let reply: AppendReply = serde_json::from_slice(&bytes).map_err(|_| Error::Response)?;
            let receipt = &reply.receipt;
            if receipt.request_id != request_id
                || receipt.length != length
                || expected_offset.is_some_and(|offset| receipt.offset != offset)
                || receipt.offset.checked_add(length) != Some(receipt.total_length)
                || receipt.generation == 0
                || reply.replayed != (status == StatusCode::OK)
            {
                return Err(Error::Response);
            }
            Ok(reply)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn head(&self, key: &str) -> Result<Response<Incoming>, Error> {
        timeout(
            self.config.timeout,
            self.send(
                Method::HEAD,
                object_target(key)?,
                HeaderMap::new(),
                Bytes::new(),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Return the current length, or `None` for an absent object.
    pub async fn length(&self, key: &str) -> Result<Option<u64>, Error> {
        let response = self.head(key).await?;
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
        let response = self.head(key).await?;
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
        let mut headers = HeaderMap::new();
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

    async fn send(
        &self,
        method: Method,
        target: PathAndQuery,
        mut headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response<Incoming>, Error> {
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
        self.http.request(request).await.map_err(Error::Transport)
    }
}

fn object_target(key: &str) -> Result<PathAndQuery, Error> {
    validate_object_key(key).map_err(|_| Error::Key)?;
    format!("/v1/objects/{}", utf8_percent_encode(key, QUERY_ESCAPE))
        .parse()
        .map_err(|_| Error::Key)
}

async fn response_bytes(response: Response<Incoming>, limit: usize) -> Result<Bytes, Error> {
    Ok(Limited::new(response.into_body(), limit)
        .collect()
        .await
        .map_err(|_| Error::Response)?
        .to_bytes())
}
