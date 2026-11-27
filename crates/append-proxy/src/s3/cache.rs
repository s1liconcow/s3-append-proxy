use super::{aws_encoded, Request};
use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::Response,
};
use http_body::Body as _;
use object_store::aws::AwsCredential;
use sha2::{Digest as _, Sha256};
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

pub(super) type Key = [u8; 32];
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const MAX_HEADERS_BYTES: usize = 16 * 1024;

pub(super) fn is_read(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

fn ignored_header(name: &str) -> bool {
    matches!(
        name,
        "authorization" | "x-amz-date" | "x-amz-security-token" | "amz-sdk-invocation-id"
    )
}

fn hash_field(hash: &mut Sha256, field: &[u8]) {
    hash.update((field.len() as u64).to_be_bytes());
    hash.update(field);
}

pub(super) fn object_key(request: &Request, version: &str) -> Option<Key> {
    let mut hash = Sha256::new();
    hash_field(&mut hash, request.headers().get(header::HOST)?.as_bytes());
    hash_field(&mut hash, request.uri().path().as_bytes());
    hash_field(&mut hash, version.as_bytes());
    Some(hash.finalize().into())
}

pub(super) fn can_replay(request: &Request, accepts_trailers: bool) -> bool {
    is_read(request.method())
        && !accepts_trailers
        && request.body().size_hint().exact() == Some(0)
        && request
            .headers()
            .get("x-amz-content-sha256")
            .is_some_and(|value| matches!(value.to_str(), Ok(EMPTY_SHA256 | "UNSIGNED-PAYLOAD")))
        && !request.headers().keys().any(|name| {
            name.as_str()
                .starts_with("x-amz-server-side-encryption-customer-")
                || matches!(
                    name.as_str(),
                    "cache-control"
                        | "pragma"
                        | "cookie"
                        | "trailer"
                        | "x-amz-trailer"
                        | "x-amz-mfa"
                        | "x-amz-decoded-content-length"
                )
        })
        && !aws_encoded(request.headers())
}

pub(super) fn reply_key(request: &Request, credential: &AwsCredential) -> Key {
    let mut hash = Sha256::new();
    for field in [
        credential.key_id.as_bytes(),
        credential.secret_key.as_bytes(),
        credential.token.as_deref().unwrap_or("").as_bytes(),
        request.method().as_str().as_bytes(),
        request
            .uri()
            .path_and_query()
            .map_or("", |target| target.as_str())
            .as_bytes(),
    ] {
        hash_field(&mut hash, field);
    }
    let headers = request.headers();
    let mut names: Vec<_> = headers
        .keys()
        .filter(|name| !ignored_header(name.as_str()))
        .collect();
    names.sort_unstable_by_key(|name| name.as_str());
    for name in names {
        hash_field(&mut hash, name.as_str().as_bytes());
        let values = headers.get_all(name);
        hash.update((values.iter().count() as u64).to_be_bytes());
        for value in &values {
            hash_field(&mut hash, value.as_bytes());
        }
    }
    hash.finalize().into()
}

#[derive(Clone, Copy)]
pub(super) struct Read {
    pub(super) key: Key,
    pub(super) generation: u64,
    pub(super) started: Instant,
}

#[derive(Clone)]
pub(super) struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    pub(super) started: Instant,
    fresh_for: Duration,
    age: Duration,
}

impl Reply {
    pub(super) fn new(
        status: StatusCode,
        headers: &HeaderMap,
        started: Instant,
        ttl: Duration,
    ) -> Option<Self> {
        if !matches!(
            status,
            StatusCode::OK
                | StatusCode::PARTIAL_CONTENT
                | StatusCode::NO_CONTENT
                | StatusCode::NOT_MODIFIED
        ) || aws_encoded(headers)
            || headers.contains_key(header::TRAILER)
            || headers.contains_key("x-amz-trailer")
            || headers.contains_key(header::SET_COOKIE)
            || headers
                .iter()
                .map(|(name, value)| name.as_str().len() + value.as_bytes().len())
                .sum::<usize>()
                > MAX_HEADERS_BYTES
        {
            return None;
        }
        for value in headers.get_all(header::VARY) {
            if value.to_str().ok()?.split(',').any(|name| {
                let name = name.trim().to_ascii_lowercase();
                name == "*" || ignored_header(&name)
            }) {
                return None;
            }
        }
        let age = match headers.get(header::AGE) {
            Some(value) => Duration::from_secs(value.to_str().ok()?.parse().ok()?),
            None => Duration::ZERO,
        };
        let mut fresh_for = ttl.saturating_sub(age);
        for value in headers.get_all(header::CACHE_CONTROL) {
            for directive in value.to_str().ok()?.split(',') {
                let (name, value) = directive
                    .trim()
                    .split_once('=')
                    .unwrap_or((directive.trim(), ""));
                match name.trim().to_ascii_lowercase().as_str() {
                    "no-store" | "no-cache" | "private" => return None,
                    "max-age" | "s-maxage" => {
                        let seconds = value.trim().trim_matches('"').parse().ok()?;
                        fresh_for = fresh_for.min(Duration::from_secs(seconds).saturating_sub(age));
                    }
                    _ => {}
                }
            }
        }
        if let Some(expires) = headers.get(header::EXPIRES) {
            let expires = httpdate::parse_http_date(expires.to_str().ok()?).ok()?;
            let remaining = expires.duration_since(SystemTime::now()).ok()?;
            fresh_for = fresh_for.min(started.elapsed().saturating_add(remaining));
        }
        let reply = Self {
            status,
            headers: headers.clone(),
            started,
            fresh_for,
            age,
        };
        reply.fresh().then_some(reply)
    }

    pub(super) fn fresh(&self) -> bool {
        self.started.elapsed() < self.fresh_for
    }

    pub(super) fn serve(mut self, body: Body) -> Response {
        let age = self.age.saturating_add(self.started.elapsed()).as_secs();
        self.headers.insert(header::AGE, HeaderValue::from(age));
        self.headers
            .insert("x-append-cache", HeaderValue::from_static("HIT"));
        let mut response = Response::new(body);
        *response.status_mut() = self.status;
        *response.headers_mut() = self.headers;
        response
    }
}
