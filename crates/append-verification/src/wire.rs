//! Controlled S3 service at object_store's signed HTTP transport boundary.
use async_trait::async_trait;
use axum::http::{header, HeaderMap, Method, StatusCode};
use bytes::Bytes;
use futures::stream;
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpResponseBody, HttpService,
    },
    ClientOptions,
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::oneshot;

pub const BUCKET: &str = "append-verification";
pub const PREFIX: &str = "scheduled-test";

tokio::task_local! {
    pub static OPERATION: u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Ticket {
    pub operation: u64,
    pub request: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Resource {
    Manifest,
    Segment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    BeforeSend,
    Transfer,
    Reply,
    Held,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    Send,
    Apply,
    Deliver,
    Fail,
    LoseReply,
    HoldReply,
}

impl Move {
    pub fn name(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Apply => "apply",
            Self::Deliver => "deliver",
            Self::Fail => "fail",
            Self::LoseReply => "lose_reply",
            Self::HoldReply => "hold_reply",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Pending {
    pub ticket: Ticket,
    pub path: String,
    pub resource: Resource,
    pub put: bool,
    pub phase: Phase,
    pub transferred: usize,
    pub committed: bool,
    pub abandoned: bool,
}

impl Pending {
    pub fn manifest_put(&self) -> bool {
        self.put && self.resource == Resource::Manifest
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Publication {
    pub step: u64,
    pub operation: u64,
    pub path: String,
    pub resource: Resource,
    pub bytes: Bytes,
}

#[derive(Debug, Serialize)]
pub struct Event {
    pub exchange: Pending,
    pub action: &'static str,
    pub status: Option<u16>,
}

#[derive(Clone, Debug)]
pub struct Wire {
    state: Arc<Mutex<State>>,
    unconditional_manifest: bool,
}

#[derive(Default, Debug)]
pub struct State {
    objects: BTreeMap<String, (Bytes, String)>,
    pending: BTreeMap<Ticket, Exchange>,
    sequence: BTreeMap<u64, u64>,
    pub publications: Vec<Publication>,
}

type Reply = Result<HttpResponse, HttpError>;

#[derive(Debug)]
struct Exchange {
    info: Pending,
    headers: HeaderMap,
    body: Bytes,
    response: Option<HttpResponse>,
    reply: oneshot::Sender<Reply>,
}

impl Exchange {
    fn pending(&self) -> Pending {
        Pending {
            abandoned: self.reply.is_closed(),
            ..self.info.clone()
        }
    }
}

impl Wire {
    pub fn new(unconditional_manifest: bool) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            unconditional_manifest,
        }
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("wire state poisoned")
    }
}

impl HttpConnector for Wire {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait]
impl HttpService for Wire {
    async fn call(&self, request: HttpRequest) -> Reply {
        let operation = OPERATION.get();
        let (parts, body) = request.into_parts();
        assert!(
            parts.headers[header::AUTHORIZATION]
                .as_bytes()
                .starts_with(b"AWS4-HMAC-SHA256 ")
                && parts.headers.contains_key("x-amz-date"),
            "expected the production client to sign storage requests"
        );
        let prefix = format!("/{BUCKET}/{PREFIX}/");
        let path = parts
            .uri
            .path()
            .strip_prefix(&prefix)
            .expect("request escaped the fixture bucket or prefix")
            .to_owned();
        let resource = if path.starts_with("objects/") && path.ends_with("/manifest.json") {
            Resource::Manifest
        } else {
            assert!(path.starts_with("segments/"), "unexpected S3 path {path}");
            Resource::Segment
        };
        let put = parts.method == Method::PUT;
        assert!(put || parts.method == Method::GET, "unexpected S3 method");
        assert!(parts.uri.query().is_none(), "unexpected S3 query");
        let body = body.collect().await?.to_bytes();
        let (reply, receive) = oneshot::channel();
        {
            let mut state = self.state();
            let sequence = state.sequence.entry(operation).or_default();
            let ticket = Ticket {
                operation,
                request: *sequence,
            };
            *sequence += 1;

            let mut headers = parts.headers;
            if self.unconditional_manifest && resource == Resource::Manifest && put {
                // Seed a missing-CAS defect in the request leaving the service.
                headers.remove(header::IF_MATCH);
                headers.remove(header::IF_NONE_MATCH);
            }
            state.pending.insert(
                ticket,
                Exchange {
                    info: Pending {
                        ticket,
                        path,
                        resource,
                        put,
                        phase: Phase::BeforeSend,
                        transferred: 0,
                        committed: false,
                        abandoned: false,
                    },
                    headers,
                    body,
                    response: None,
                    reply,
                },
            );
        }
        receive.await.expect("wire dropped a live exchange")
    }
}

impl State {
    pub fn pending(&self) -> Vec<Pending> {
        self.pending.values().map(Exchange::pending).collect()
    }

    /// A request dropped before transmission cannot publish. An in-flight
    /// manifest PUT can still finish remotely after the client stops waiting.
    pub fn discard_abandoned(&mut self) {
        self.pending.retain(|_, exchange| {
            !exchange.reply.is_closed()
                || (exchange.info.manifest_put() && exchange.info.phase == Phase::Transfer)
        });
    }

    pub fn has_committed(&self, operation: u64) -> bool {
        self.publications
            .iter()
            .any(|put| put.operation == operation && put.resource == Resource::Manifest)
    }

    pub fn perform(&mut self, ticket: Ticket, action: Move, step: u64) -> Event {
        let mut exchange = self.pending.remove(&ticket).expect("unknown wire ticket");
        let mut event = Event {
            exchange: exchange.pending(),
            action: action.name(),
            status: None,
        };
        match action {
            Move::Send => {
                assert_eq!(exchange.info.phase, Phase::BeforeSend);
                exchange.info.phase = Phase::Transfer;
                // A partial upload is staged outside the visible object map.
                exchange.info.transferred = exchange.body.len() / 2;
                self.pending.insert(ticket, exchange);
            }
            Move::Apply => {
                assert_eq!(exchange.info.phase, Phase::Transfer);
                let response = self.apply(&mut exchange, step);
                event.status = Some(response.status().as_u16());
                event.exchange.committed = exchange.info.committed;
                if !exchange.reply.is_closed() {
                    exchange.response = Some(response);
                    exchange.info.phase = Phase::Reply;
                    exchange.info.transferred = exchange.body.len();
                    self.pending.insert(ticket, exchange);
                }
            }
            Move::Deliver => {
                assert_eq!(exchange.info.phase, Phase::Reply);
                let _ = exchange.reply.send(Ok(exchange.response.unwrap()));
            }
            Move::Fail | Move::LoseReply => {
                let kind = if action == Move::LoseReply {
                    assert!(exchange.info.committed && exchange.info.phase == Phase::Reply);
                    HttpErrorKind::Interrupted
                } else if exchange.info.phase == Phase::Transfer {
                    HttpErrorKind::Request
                } else {
                    assert_eq!(exchange.info.phase, Phase::BeforeSend);
                    HttpErrorKind::Connect
                };
                let error = HttpError::new(kind, io::Error::other("scheduled transport failure"));
                let _ = exchange.reply.send(Err(error));
            }
            Move::HoldReply => {
                assert_eq!(exchange.info.phase, Phase::Reply);
                exchange.info.phase = Phase::Held;
                self.pending.insert(ticket, exchange);
            }
        }
        event
    }

    fn apply(&mut self, exchange: &mut Exchange, step: u64) -> HttpResponse {
        let info = &mut exchange.info;
        let current = self.objects.get(&info.path);
        if !info.put {
            return match current {
                None => xml(StatusCode::NOT_FOUND, "NoSuchKey"),
                Some((bytes, etag)) => {
                    let split = bytes.len().div_ceil(2);
                    let frames = [bytes.slice(..split), bytes.slice(split..)]
                        .into_iter()
                        .filter(|chunk| !chunk.is_empty())
                        .map(|chunk| Ok(Frame::data(chunk)));
                    axum::http::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::ETAG, etag)
                        .header(header::CONTENT_LENGTH, bytes.len())
                        .header(header::LAST_MODIFIED, "Wed, 21 Oct 2015 07:28:00 GMT")
                        .body(HttpResponseBody::new(StreamBody::new(stream::iter(frames))))
                        .unwrap()
                }
            };
        }

        let create = exchange.headers.get(header::IF_NONE_MATCH);
        let update = exchange.headers.get(header::IF_MATCH);
        let accepted = match (create, update) {
            (Some(value), None) => value == "*" && current.is_none(),
            (None, Some(value)) => {
                current.is_some_and(|(_, etag)| value.as_bytes() == etag.as_bytes())
            }
            (None, None) => true,
            (Some(_), Some(_)) => return xml(StatusCode::BAD_REQUEST, "InvalidRequest"),
        };
        if !accepted {
            return xml(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
        }
        // Publication and version change are one indivisible fixture action.
        let etag = format!("\"opaque-{}-token\"", self.publications.len());
        self.objects
            .insert(info.path.clone(), (exchange.body.clone(), etag.clone()));
        self.publications.push(Publication {
            step,
            operation: info.ticket.operation,
            path: info.path.clone(),
            resource: info.resource,
            bytes: exchange.body.clone(),
        });
        info.committed = true;
        axum::http::Response::builder()
            .status(StatusCode::OK)
            .header(header::ETAG, etag)
            .body(empty())
            .unwrap()
    }
}

fn xml(status: StatusCode, code: &str) -> HttpResponse {
    let bytes = Bytes::from(format!("<Error><Code>{code}</Code></Error>"));
    axum::http::Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, bytes.len())
        .header(header::CONTENT_TYPE, "application/xml")
        .body(HttpResponseBody::new(
            Full::new(bytes).map_err(|error| match error {}),
        ))
        .unwrap()
}

fn empty() -> HttpResponseBody {
    HttpResponseBody::new(Full::new(Bytes::new()).map_err(|error| match error {}))
}
