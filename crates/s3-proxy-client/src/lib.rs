//! Asynchronous clients for the native S3 gateway and append service.
//!
//! Clone one [Client] to share its connection pool. [Client::execute] accepts
//! arbitrary S3 REST targets and streams both bodies. The caller owns S3
//! status and XML handling, body deadlines, and retries.
//! [append::AppendClient] uses the separate append API. It can open a shared
//! [B+ tree](btree). The `database` feature adds SQLite transactions and queries.

pub mod append;
pub mod btree;
#[cfg(feature = "database")]
pub mod database;
mod store;

use bytes::Bytes;
use chrono::Utc;
use http::{
    header, uri::PathAndQuery, HeaderMap, HeaderName, HeaderValue, Method, Request, Response, Uri,
};
use http_body::Body;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client as HttpClient},
    rt::{TokioExecutor, TokioTimer},
};
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use s3s_sigv4::{
    calculate_signature, create_canonical_request_with_raw_uri_path, create_string_to_sign,
    AmzDate, Payload,
};
use sha2::{Digest, Sha256};
use std::{error::Error as StdError, ops::Range, sync::Arc, time::Duration};
use thiserror::Error;

type BoxError = Box<dyn StdError + Send + Sync>;
type RequestBody = UnsyncBoxBody<Bytes, BoxError>;
type Transport = HttpClient<HttpsConnector<HttpConnector>, RequestBody>;
const PAYLOAD_HASH: &str = "x-amz-content-sha256";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const QUERY_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
const KEY_ESCAPE: &AsciiSet = &QUERY_ESCAPE.remove(b'/');

pub struct Credentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

impl Credentials {
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            session_token: None,
        }
    }

    /// Use temporary credentials in signature-preserving mode.
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("endpoint must be an HTTPS origin, or an HTTP origin with allow_http")]
    Endpoint,
    #[error("invalid SigV4 region or credentials")]
    Identity,
    #[error("invalid S3 request target")]
    Target,
    #[error("invalid SigV4 request header or payload hash")]
    Signing,
    #[error("S3 byte range must be nonempty")]
    Range,
    #[error("could not load TLS root certificates")]
    Tls(#[source] std::io::Error),
    #[error("S3 response headers timed out")]
    Timeout,
    #[error("could not complete the S3 HTTP request")]
    Transport(#[source] hyper_util::client::legacy::Error),
}

pub struct ClientBuilder {
    endpoint: Uri,
    region: String,
    credentials: Credentials,
    allow_http: bool,
    header_timeout: Duration,
}

impl ClientBuilder {
    pub fn allow_http(mut self, allow: bool) -> Self {
        self.allow_http = allow;
        self
    }

    /// Time allowed to send the request and receive response headers.
    pub fn header_timeout(mut self, timeout: Duration) -> Self {
        self.header_timeout = timeout;
        self
    }

    pub fn build(self) -> Result<Client, Error> {
        let host = endpoint_host(&self.endpoint, self.allow_http)?;
        if self.region.is_empty()
            || !self
                .region
                .bytes()
                .all(|byte| byte == b'-' || byte.is_ascii_alphanumeric())
            || self.credentials.access_key.is_empty()
            || self.credentials.secret_key.is_empty()
            || !self.credentials.access_key.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
            })
        {
            return Err(Error::Identity);
        }
        Ok(Client {
            config: Arc::new(Config {
                endpoint: self.endpoint,
                host,
                region: self.region,
                credentials: self.credentials,
                header_timeout: self.header_timeout,
            }),
            http: new_transport()?,
        })
    }
}

struct Config {
    endpoint: Uri,
    host: HeaderValue,
    region: String,
    credentials: Credentials,
    header_timeout: Duration,
}

#[derive(Clone)]
pub struct Client {
    config: Arc<Config>,
    http: Transport,
}

impl Client {
    pub fn builder(
        endpoint: Uri,
        region: impl Into<String>,
        credentials: Credentials,
    ) -> ClientBuilder {
        ClientBuilder {
            endpoint,
            region: region.into(),
            credentials,
            allow_http: false,
            header_timeout: Duration::from_secs(120),
        }
    }

    pub async fn get(&self, bucket: &str, key: &str) -> Result<Response<Incoming>, Error> {
        self.execute(
            Method::GET,
            object_target(bucket, key)?,
            HeaderMap::new(),
            Empty::new(),
        )
        .await
    }

    pub async fn head(&self, bucket: &str, key: &str) -> Result<Response<Incoming>, Error> {
        self.execute(
            Method::HEAD,
            object_target(bucket, key)?,
            HeaderMap::new(),
            Empty::new(),
        )
        .await
    }

    /// Range endpoints are zero-based, with an exclusive end.
    pub async fn get_range(
        &self,
        bucket: &str,
        key: &str,
        range: Range<u64>,
    ) -> Result<Response<Incoming>, Error> {
        if range.is_empty() {
            return Err(Error::Range);
        }
        let mut headers = HeaderMap::new();
        let range = format!("bytes={}-{}", range.start, range.end - 1);
        headers.insert(
            header::RANGE,
            HeaderValue::from_str(&range).expect("numeric range"),
        );
        self.execute(
            Method::GET,
            object_target(bucket, key)?,
            headers,
            Empty::new(),
        )
        .await
    }

    /// Sign a shared in-memory payload without copying it.
    pub async fn put_bytes(
        &self,
        bucket: &str,
        key: &str,
        bytes: Bytes,
    ) -> Result<Response<Incoming>, Error> {
        let mut headers = HeaderMap::new();
        headers.insert(
            PAYLOAD_HASH,
            HeaderValue::from_str(&hex::encode(Sha256::digest(&bytes))).expect("hex SHA-256"),
        );
        self.execute(
            Method::PUT,
            object_target(bucket, key)?,
            headers,
            Full::new(bytes),
        )
        .await
    }

    /// Send an arbitrary path-style REST request, including multipart and
    /// bucket operations. The path and query should already be percent-encoded.
    /// Supply a payload hash if required by your upstream. With no supplied
    /// hash, empty bodies use the empty SHA-256 and other bodies stream with
    /// `UNSIGNED-PAYLOAD`. All upstream status codes remain in the response.
    pub async fn execute<B>(
        &self,
        method: Method,
        target: PathAndQuery,
        mut headers: HeaderMap,
        body: B,
    ) -> Result<Response<Incoming>, Error>
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        if !target.path().starts_with('/') {
            return Err(Error::Target);
        }
        headers
            .entry(PAYLOAD_HASH)
            .or_insert(HeaderValue::from_static(
                if body.size_hint().exact() == Some(0) {
                    EMPTY_SHA256
                } else {
                    "UNSIGNED-PAYLOAD"
                },
            ));
        self.config.sign(&method, &target, &mut headers)?;
        let request = request(&self.config.endpoint, method, target, headers, body)?;
        tokio::time::timeout(self.config.header_timeout, self.http.request(request))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Transport)
    }
}

fn endpoint_host(endpoint: &Uri, allow_http: bool) -> Result<HeaderValue, Error> {
    let scheme = endpoint.scheme_str();
    let authority = endpoint.authority().ok_or(Error::Endpoint)?;
    if !(scheme == Some("https") || (allow_http && scheme == Some("http")))
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || authority.as_str().contains('@')
    {
        return Err(Error::Endpoint);
    }
    HeaderValue::from_str(authority.as_str()).map_err(|_| Error::Endpoint)
}

fn new_transport() -> Result<Transport, Error> {
    let mut tcp = HttpConnector::new();
    tcp.enforce_http(false);
    tcp.set_nodelay(true);
    tcp.set_connect_timeout(Some(Duration::from_secs(5)));
    let connector = HttpsConnectorBuilder::new()
        .with_native_roots()
        .map_err(Error::Tls)?
        .https_or_http()
        .enable_http1()
        .enable_http2()
        .wrap_connector(tcp);
    Ok(HttpClient::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(Duration::from_secs(90))
        .retry_canceled_requests(false)
        .build(connector))
}

fn request<B>(
    endpoint: &Uri,
    method: Method,
    target: PathAndQuery,
    headers: HeaderMap,
    body: B,
) -> Result<Request<RequestBody>, Error>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let uri = Uri::builder()
        .scheme(endpoint.scheme().unwrap().clone())
        .authority(endpoint.authority().unwrap().clone())
        .path_and_query(target)
        .build()
        .map_err(|_| Error::Target)?;
    let mut request = Request::new(body.map_err(Into::into).boxed_unsync());
    *request.method_mut() = method;
    *request.uri_mut() = uri;
    *request.headers_mut() = headers;
    Ok(request)
}

impl Config {
    fn sign(
        &self,
        method: &Method,
        target: &PathAndQuery,
        headers: &mut HeaderMap,
    ) -> Result<(), Error> {
        let now = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let date = AmzDate::parse(&now).map_err(|_| Error::Signing)?;
        headers.insert(header::HOST, self.host.clone());
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&now).map_err(|_| Error::Signing)?,
        );
        headers.remove("x-amz-security-token");
        if let Some(token) = &self.credentials.session_token {
            let mut token = HeaderValue::from_str(token).map_err(|_| Error::Signing)?;
            token.set_sensitive(true);
            headers.insert("x-amz-security-token", token);
        }
        let hash = headers[PAYLOAD_HASH].to_str().map_err(|_| Error::Signing)?;
        let payload = match hash {
            "UNSIGNED-PAYLOAD" => Payload::Unsigned,
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Payload::UnsignedMultipleChunksWithTrailer,
            hash if hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()) =>
            {
                Payload::SingleChunk(hash)
            }
            _ => return Err(Error::Signing),
        };
        if headers.get_all(PAYLOAD_HASH).iter().count() != 1 {
            return Err(Error::Signing);
        }
        let mut names: Vec<_> = headers
            .keys()
            .map(HeaderName::as_str)
            .filter(|name| {
                !matches!(
                    *name,
                    "authorization"
                        | "connection"
                        | "content-length"
                        | "expect"
                        | "keep-alive"
                        | "proxy-authorization"
                        | "te"
                        | "transfer-encoding"
                        | "upgrade"
                        | "user-agent"
                )
            })
            .collect();
        names.sort_unstable();
        let mut signed = Vec::new();
        for name in &names {
            for value in headers.get_all(*name) {
                signed.push((*name, value.to_str().map_err(|_| Error::Signing)?));
            }
        }
        let query = if let Some(query) = target.query().filter(|query| !query.is_empty()) {
            query
                .split('&')
                .map(|pair| {
                    let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
                    Ok((
                        percent_decode_str(name)
                            .decode_utf8()
                            .map_err(|_| Error::Target)?,
                        percent_decode_str(value)
                            .decode_utf8()
                            .map_err(|_| Error::Target)?,
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?
        } else {
            Vec::new()
        };
        let mut query: Vec<_> = query
            .iter()
            .map(|(name, value)| (name.as_ref(), value.as_ref()))
            .collect();
        query.sort_by_cached_key(|(name, value)| {
            (
                utf8_percent_encode(name, QUERY_ESCAPE).to_string(),
                utf8_percent_encode(value, QUERY_ESCAPE).to_string(),
            )
        });
        let canonical = create_canonical_request_with_raw_uri_path(
            method.as_str(),
            target.path(),
            &query,
            &signed,
            payload,
        );
        let to_sign = create_string_to_sign(&canonical, &date, &self.region, "s3");
        let signature = calculate_signature(
            &to_sign,
            self.credentials.secret_key.as_bytes(),
            &date,
            &self.region,
            "s3",
        );
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}/{}/s3/aws4_request, SignedHeaders={}, Signature={signature}",
            self.credentials.access_key, date.fmt_date(), self.region, names.join(";"),
        );
        let mut authorization =
            HeaderValue::from_str(&authorization).map_err(|_| Error::Signing)?;
        authorization.set_sensitive(true);
        headers.insert(header::AUTHORIZATION, authorization);
        Ok(())
    }
}

/// Build a path-style object target without normalizing repeated slashes or dot segments.
pub fn object_target(bucket: &str, key: &str) -> Result<PathAndQuery, Error> {
    if bucket.is_empty()
        || key.is_empty()
        || !bucket
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
    {
        return Err(Error::Target);
    }
    format!("/{bucket}/{}", utf8_percent_encode(key, KEY_ESCAPE))
        .parse()
        .map_err(|_| Error::Target)
}
