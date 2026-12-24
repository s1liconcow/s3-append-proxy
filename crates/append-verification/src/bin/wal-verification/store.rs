//! A shared bucket whose every request waits for an explicit scheduling choice.
//! Each proxy process holds its own `Gate`. Dropping a process abandons its
//! requests, and an abandoned mutation can still take effect remotely.
use async_trait::async_trait;
use bytes::Bytes;
use futures::{
    stream::{self, BoxStream},
    StreamExt,
};
use object_store::{
    path::Path, Attributes, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fmt, io,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::oneshot;

/// A defect introduced at the storage boundary to test the oracle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Mutant {
    /// Ignore the precondition on every root publication.
    UnconditionalRoot,
    /// Report success for the third root publication and discard its bytes.
    PhantomPublish,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Get,
    Put,
    List,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    Apply,
    Deliver,
    Fail,
    LoseReply,
}

impl Move {
    pub fn name(self) -> &'static str {
        match self {
            Self::Apply => "apply",
            Self::Deliver => "deliver",
            Self::Fail => "fail",
            Self::LoseReply => "lose_reply",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Pending {
    pub ticket: u64,
    pub process: usize,
    pub kind: Kind,
    pub path: String,
    /// A range GET past the block header, which only a client read issues.
    pub payload: bool,
    pub applied: bool,
    /// The mutation took effect. Always false for reads.
    pub committed: bool,
    pub abandoned: bool,
}

impl Pending {
    pub fn root_put(&self) -> bool {
        self.kind == Kind::Put && is_root(&self.path)
    }
    pub fn block_put(&self) -> bool {
        self.kind == Kind::Put && is_block(&self.path)
    }
}

pub fn is_root(path: &str) -> bool {
    path.ends_with("/head")
}
pub fn is_block(path: &str) -> bool {
    path.contains("/blocks/")
}

/// The result of one scheduled storage action.
#[derive(Debug, Serialize)]
pub struct Event {
    pub exchange: Pending,
    pub action: &'static str,
    pub result: &'static str,
}

enum Answer {
    Object(ObjectMeta, Range<u64>, Bytes),
    Stored(String),
    Listed(Vec<ObjectMeta>),
    Deleted,
}

enum Call {
    /// A range and the validator the caller already holds.
    Get(Option<GetRange>, Option<String>),
    Put(PutMode, Bytes),
    List,
    Delete,
}

struct Exchange {
    info: Pending,
    call: Call,
    answer: Option<Result<Answer>>,
    reply: oneshot::Sender<Result<Answer>>,
}

#[derive(Default)]
pub struct State {
    pub objects: BTreeMap<String, Bytes>,
    pending: BTreeMap<u64, Exchange>,
    sequence: u64,
    roots: u64,
}

#[derive(Clone)]
pub struct Bucket {
    state: Arc<Mutex<State>>,
    mutant: Option<Mutant>,
}

impl Bucket {
    pub fn new(mutant: Option<Mutant>) -> Self {
        Self {
            state: Arc::default(),
            mutant,
        }
    }
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("bucket state poisoned")
    }
    pub fn gate(&self, process: usize) -> Gate {
        Gate {
            bucket: self.clone(),
            process,
        }
    }

    pub fn pending(&self) -> Vec<Pending> {
        self.state()
            .pending
            .values()
            .map(|e| Pending {
                abandoned: e.reply.is_closed(),
                ..e.info.clone()
            })
            .collect()
    }

    /// An abandoned read has no effect. A mutation may still be in flight.
    pub fn discard_abandoned(&self) {
        self.state().pending.retain(|_, e| {
            !e.reply.is_closed()
                || (!e.info.applied && matches!(e.info.kind, Kind::Put | Kind::Delete))
        });
    }

    pub fn perform(&self, ticket: u64, action: Move) -> Event {
        let mut state = self.state();
        let mut exchange = state.pending.remove(&ticket).expect("unknown ticket");
        exchange.info.abandoned = exchange.reply.is_closed();
        let mut result = "ok";
        match action {
            Move::Apply => {
                assert!(!exchange.info.applied);
                let answer = state.apply(&mut exchange, self.mutant);
                result = match &answer {
                    Ok(_) => "ok",
                    Err(Error::NotFound { .. }) => "missing",
                    Err(Error::NotModified { .. }) => "unchanged",
                    Err(_) => "conflict",
                };
                exchange.info.applied = true;
                exchange.answer = Some(answer);
            }
            Move::Deliver => {
                let answer = exchange.answer.take().expect("nothing to deliver");
                let info = exchange.info.clone();
                let _ = exchange.reply.send(answer);
                return Event {
                    exchange: info,
                    action: action.name(),
                    result,
                };
            }
            Move::Fail | Move::LoseReply => {
                assert_eq!(exchange.info.applied, action == Move::LoseReply);
                let info = exchange.info.clone();
                let _ = exchange.reply.send(Err(Error::Generic {
                    store: "scheduled",
                    source: Box::new(io::Error::other("scheduled transport failure")),
                }));
                return Event {
                    exchange: info,
                    action: action.name(),
                    result: "error",
                };
            }
        }
        let info = exchange.info.clone();
        if !info.abandoned {
            state.pending.insert(ticket, exchange);
        }
        Event {
            exchange: info,
            action: action.name(),
            result,
        }
    }
}

/// Like S3, an identical body yields an identical validator.
fn etag(bytes: &[u8]) -> String {
    format!("\"{}\"", hex::encode(&Sha256::digest(bytes)[..16]))
}

fn meta(path: &str, bytes: &[u8]) -> ObjectMeta {
    ObjectMeta {
        location: Path::from(path),
        last_modified: Default::default(),
        size: bytes.len() as u64,
        e_tag: Some(etag(bytes)),
        version: None,
    }
}

fn refused(what: &'static str) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(io::Error::other(what))
}

impl State {
    fn apply(&mut self, exchange: &mut Exchange, mutant: Option<Mutant>) -> Result<Answer> {
        let path = exchange.info.path.clone();
        let current = self.objects.get(&path);
        match &exchange.call {
            Call::Get(range, known) => {
                let Some(bytes) = current else {
                    return Err(Error::NotFound {
                        path,
                        source: refused("missing"),
                    });
                };
                if known.as_ref().is_some_and(|tag| *tag == etag(bytes)) {
                    return Err(Error::NotModified {
                        path,
                        source: refused("unchanged"),
                    });
                }
                let all = 0..bytes.len() as u64;
                let range = match range {
                    None => all,
                    Some(GetRange::Bounded(r)) => r.start..r.end.min(all.end),
                    Some(other) => panic!("unexpected range {other:?}"),
                };
                let body = bytes.slice(range.start as usize..range.end as usize);
                Ok(Answer::Object(meta(&path, bytes), range, body))
            }
            Call::Put(mode, bytes) => {
                let root = is_root(&path);
                if !(root && mutant == Some(Mutant::UnconditionalRoot)) {
                    match mode {
                        PutMode::Create if current.is_some() => {
                            return Err(Error::AlreadyExists {
                                path,
                                source: refused("exists"),
                            });
                        }
                        PutMode::Update(version)
                            if current.map(|b| etag(b)) != version.e_tag
                                || version.e_tag.is_none() =>
                        {
                            return Err(Error::Precondition {
                                path,
                                source: refused("validator changed"),
                            });
                        }
                        PutMode::Overwrite => panic!("unconditional PUT to {path}"),
                        _ => {}
                    }
                }
                let tag = etag(bytes);
                if root {
                    self.roots += 1;
                    if self.roots == 3 && mutant == Some(Mutant::PhantomPublish) {
                        return Ok(Answer::Stored(tag));
                    }
                }
                self.objects.insert(path, bytes.clone());
                exchange.info.committed = true;
                Ok(Answer::Stored(tag))
            }
            Call::List => Ok(Answer::Listed(
                self.objects
                    .iter()
                    .filter(|(name, _)| name.starts_with(&format!("{path}/")))
                    .map(|(name, bytes)| meta(name, bytes))
                    .collect(),
            )),
            Call::Delete => {
                exchange.info.committed = self.objects.remove(&path).is_some();
                Ok(Answer::Deleted)
            }
        }
    }
}

#[derive(Clone)]
pub struct Gate {
    bucket: Bucket,
    process: usize,
}

impl fmt::Debug for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scheduled bucket for process {}", self.process)
    }
}
impl fmt::Display for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl Gate {
    async fn call(&self, kind: Kind, path: String, call: Call) -> Result<Answer> {
        let (reply, receive) = oneshot::channel();
        {
            let mut state = self.bucket.state();
            let payload = matches!(&call, Call::Get(Some(GetRange::Bounded(r)), _) if r.start > 0);
            let ticket = state.sequence;
            state.sequence += 1;
            state.pending.insert(
                ticket,
                Exchange {
                    info: Pending {
                        ticket,
                        process: self.process,
                        kind,
                        path,
                        payload,
                        applied: false,
                        committed: false,
                        abandoned: false,
                    },
                    call,
                    answer: None,
                    reply,
                },
            );
        }
        receive.await.expect("bucket dropped a live exchange")
    }
}

#[async_trait]
impl ObjectStore for Gate {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let call = Call::Put(opts.mode, payload.into());
        match self.call(Kind::Put, location.to_string(), call).await? {
            Answer::Stored(tag) => Ok(PutResult {
                e_tag: Some(tag),
                version: None,
            }),
            _ => unreachable!(),
        }
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(Error::NotImplemented)
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // Refuse options this bucket would otherwise ignore silently.
        assert!(
            !options.head
                && options.if_match.is_none()
                && options.if_modified_since.is_none()
                && options.if_unmodified_since.is_none()
                && options.version.is_none(),
            "unsupported GET options {options:?}"
        );
        let call = Call::Get(options.range, options.if_none_match);
        match self.call(Kind::Get, location.to_string(), call).await? {
            Answer::Object(meta, range, bytes) => Ok(GetResult {
                payload: GetResultPayload::Stream(stream::iter([Ok(bytes)]).boxed()),
                meta,
                range,
                attributes: Attributes::default(),
            }),
            _ => unreachable!(),
        }
    }
    async fn delete(&self, location: &Path) -> Result<()> {
        self.call(Kind::Delete, location.to_string(), Call::Delete)
            .await
            .map(|_| ())
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let gate = self.clone();
        let prefix = prefix.expect("the WAL lists one prefix").to_string();
        stream::once(async move {
            let items = match gate.call(Kind::List, prefix, Call::List).await {
                Ok(Answer::Listed(items)) => items.into_iter().map(Ok).collect(),
                Err(error) => vec![Err(error)],
                Ok(_) => unreachable!(),
            };
            stream::iter(items)
        })
        .flatten()
        .boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(Error::NotImplemented)
    }
    async fn copy(&self, _: &Path, _: &Path) -> Result<()> {
        Err(Error::NotImplemented)
    }
    async fn copy_if_not_exists(&self, _: &Path, _: &Path) -> Result<()> {
        Err(Error::NotImplemented)
    }
}
