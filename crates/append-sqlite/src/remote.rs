//! What a process says to the coordinator of a database, and what comes back.
use crate::{
    extension::local,
    hlc::{self, Timestamp},
    hub::{Base, Outcome, Txn},
    journal::{parse, Frame, Header, Lease, BLOCK},
    map::Blocks,
};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use s3_proxy_client::append::{AppendClient, Method, StatusCode};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};
use tokio::{task::JoinHandle, time::timeout};

/// Largest transaction that a coordinator takes, and the largest reply.
pub const LIMIT: usize = 256 * 1024 * 1024;
/// Time to answer what a coordinator knows by heart.
const QUICK: Duration = Duration::from_secs(3);
/// A turn ends when its owner is silent for this long.
pub const PATIENCE: Duration = Duration::from_secs(3);

/// Why a coordinator did not do what it was asked.
#[derive(Debug)]
pub enum Refusal {
    /// It is not the coordinator, at least not under this lease.
    Moved,
    Busy,
    Silent(String),
    /// It answered that something is wrong.
    Failed(String),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Moved => f.write_str("the database has another coordinator"),
            Self::Busy => f.write_str("the coordinator is busy"),
            Self::Silent(error) => write!(f, "the coordinator does not answer: {error}"),
            Self::Failed(error) => write!(f, "the coordinator failed: {error}"),
        }
    }
}

impl std::error::Error for Refusal {}

/// The JSON at the beginning of a message, and the bytes that follow it.
pub fn pack(head: &impl Serialize, rest: impl IntoIterator<Item = Bytes>) -> Bytes {
    let mut bytes = vec![0; 8];
    serde_json::to_writer(&mut bytes, head).expect("plain values");
    let length = bytes.len() as u64 - 8;
    bytes[..8].copy_from_slice(&length.to_le_bytes());
    rest.into_iter()
        .for_each(|part| bytes.extend_from_slice(&part));
    bytes.into()
}

pub fn unpack<T: DeserializeOwned>(mut bytes: Bytes) -> Result<(T, Bytes)> {
    ensure!(bytes.len() >= 8, "short message");
    let length = u64::from_le_bytes(bytes.split_to(8)[..].try_into()?) as usize;
    ensure!(bytes.len() >= length, "short message");
    let head = serde_json::from_slice(&bytes.split_to(length))?;
    Ok((head, bytes))
}

/// The blocks of these runs from the bytes of all of them.
fn split(runs: &[(u32, u32)], bytes: &Bytes) -> Result<BTreeMap<u32, Bytes>> {
    let count = runs.iter().map(|run| run.1 as usize).sum::<usize>();
    ensure!(bytes.len() == count * BLOCK, "wrong length of blocks");
    let blocks = runs.iter().flat_map(|&(first, n)| first..first + n);
    let parts = bytes.chunks(BLOCK).map(Bytes::copy_from_slice);
    Ok(blocks.zip(parts).collect())
}

fn runs(blocks: &BTreeMap<u32, Bytes>) -> Vec<(u32, u32)> {
    let mut set = Blocks::default();
    blocks.keys().for_each(|&block| set.insert(block));
    set.runs()
}

#[derive(Serialize, Deserialize)]
pub struct ViewHead {
    pub term: String,
    pub hlc: Timestamp,
    /// For how much longer writers should take turns.
    pub hot: Duration,
    /// The position that the frames lead to, and where the first of them starts.
    pub seq: u64,
    pub after: u64,
    /// The length of all frames.
    pub frames: usize,
    pub accepted: Option<(u64, u64)>,
    pub size: u64,
    pub layer: Vec<(u32, u32)>,
}

pub fn pack_view(mut head: ViewHead, frames: &[Arc<Frame>], layer: &BTreeMap<u32, Bytes>) -> Bytes {
    head.frames = frames.iter().map(|frame| frame.bytes.len()).sum();
    head.layer = runs(layer);
    let frames = frames.iter().map(|frame| frame.bytes.clone());
    pack(&head, frames.chain(layer.values().cloned()))
}

pub struct View {
    pub seq: u64,
    /// For how much longer writers should take turns.
    pub hot: Duration,
    pub frames: Vec<Arc<Frame>>,
    pub accepted: Option<(u64, u64)>,
    pub layer: BTreeMap<u32, Bytes>,
    pub size: u64,
}

#[derive(Serialize, Deserialize)]
pub struct CommitHead {
    pub term: String,
    pub hlc: Timestamp,
    pub id: String,
    pub base: Base,
    pub reads: Vec<(u32, u32)>,
    pub writes: Vec<(u32, u32)>,
    pub pages: bool,
    pub rest: bool,
    pub size: u64,
    pub turn: Option<String>,
}

impl CommitHead {
    pub fn txn(self, blocks: &Bytes) -> Result<Txn> {
        Ok(Txn {
            writes: split(&self.writes, blocks)?,
            id: self.id,
            base: self.base,
            reads: Blocks::from_runs(&self.reads),
            pages: self.pages,
            size: self.size,
            rest: self.rest,
        })
    }
}

/// What became of a transaction.
#[derive(Serialize, Deserialize)]
pub struct CommitReply {
    pub term: String,
    /// For how much longer writers should take turns.
    pub hot: Duration,
    pub result: CommitResult,
}

#[derive(Serialize, Deserialize)]
pub enum CommitResult {
    Stored {
        header: Box<Header>,
        head: usize,
        alone: bool,
    },
    Conflict,
    Unknown(String),
}

#[derive(Serialize, Deserialize)]
pub struct TurnHead {
    pub term: String,
    pub hlc: Timestamp,
    pub base: Base,
}

#[derive(Serialize, Deserialize)]
pub struct TurnReply {
    pub term: String,
    pub id: String,
    pub current: bool,
}

pub struct Remote {
    client: AppendClient,
    path: String,
    pub term: String,
}

impl Remote {
    pub fn new(client: &AppendClient, name: &str, lease: &Lease) -> Result<Self> {
        let url = lease.url.parse().context("the coordinator's address")?;
        Ok(Self {
            client: match lease.client {
                true => client.at(url, local(&lease.url))?.anonymous(),
                false => client.at(url, local(&lease.url))?,
            },
            path: format!("/v1/databases/{name}"),
            term: lease.term.clone(),
        })
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
        patience: Duration,
    ) -> Result<Bytes, Refusal> {
        let target = format!("{}/{path}", self.path);
        let reply = timeout(patience, self.client.call(method, &target, body, LIMIT));
        let silent = |error: &dyn fmt::Display| Refusal::Silent(error.to_string());
        let (status, body) = reply
            .await
            .map_err(|error| silent(&error))?
            .map_err(|error| silent(&error))?;
        match status {
            StatusCode::OK => Ok(body),
            StatusCode::MISDIRECTED_REQUEST => Err(Refusal::Moved),
            StatusCode::SERVICE_UNAVAILABLE => Err(Refusal::Busy),
            StatusCode::BAD_REQUEST
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNAUTHORIZED
            | StatusCode::INTERNAL_SERVER_ERROR => {
                let text = String::from_utf8_lossy(&body);
                Err(Refusal::Failed(format!("{status}: {text}")))
            }
            // Something else may listen at this address by now.
            _ => Err(silent(&status)),
        }
    }

    /// Whether the reply comes from the holder of the lease.
    fn check(&self, term: &str) -> Result<(), Refusal> {
        match term == self.term {
            true => Ok(()),
            false => Err(Refusal::Moved),
        }
    }

    pub async fn answers(&self) -> bool {
        let path = format!("holder?term={}", self.term);
        let reply = self.call(Method::GET, &path, Bytes::new(), QUICK).await;
        reply.is_ok_and(|term| *term == *self.term.as_bytes())
    }

    /// The commits after a position. With a turn, also what is not stored yet.
    pub async fn view(&self, after: u64, turn: Option<&str>) -> Result<View, Refusal> {
        let mut path = format!("view?term={}&after={after}", self.term);
        if let Some(turn) = turn {
            path += &format!("&turn={turn}");
        }
        let body = self.call(Method::GET, &path, Bytes::new(), QUICK).await?;
        let read = || {
            let (head, mut rest) = unpack::<ViewHead>(body)?;
            ensure!(rest.len() >= head.frames, "short message");
            let frames = parse(rest.split_to(head.frames), head.after)?;
            let layer = split(&head.layer, &rest)?;
            anyhow::Ok((head, frames, layer))
        };
        let (head, frames, layer) = read().map_err(|error| Refusal::Silent(error.to_string()))?;
        self.check(&head.term)?;
        hlc::observe(head.hlc);
        Ok(View {
            seq: head.seq,
            hot: head.hot,
            frames: frames.into_iter().map(Arc::new).collect(),
            accepted: head.accepted,
            layer,
            size: head.size,
        })
    }

    pub async fn commit(
        &self,
        txn: &Txn,
        mut turn: Option<Turn>,
    ) -> Result<(Outcome, Duration), Refusal> {
        let head = CommitHead {
            term: self.term.clone(),
            hlc: hlc::next(),
            id: txn.id.clone(),
            base: txn.base,
            reads: txn.reads.runs(),
            writes: runs(&txn.writes),
            pages: txn.pages,
            rest: txn.rest,
            size: txn.size,
            turn: turn.as_ref().map(|turn| turn.id.clone()),
        };
        let body = pack(&head, txn.writes.values().cloned());
        if body.len() > LIMIT {
            return Err(Refusal::Failed("the transaction is too large".into()));
        }
        let mut attempt = 0;
        let body = loop {
            // The coordinator knows by the ID if it had this before.
            let wait = Duration::from_secs(30);
            let reply = self.call(Method::POST, "commit", body.clone(), wait).await;
            match reply {
                Err(Refusal::Silent(_) | Refusal::Busy) if attempt < 3 => {
                    tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
                    attempt += 1;
                }
                Err(Refusal::Busy) => return Err(Refusal::Silent("it is busy".into())),
                reply => break reply?,
            }
        };
        if let Some(turn) = &mut turn {
            turn.spent = true;
        }
        let (reply, _) =
            unpack::<CommitReply>(body).map_err(|error| Refusal::Silent(error.to_string()))?;
        self.check(&reply.term)?;
        let outcome = match reply.result {
            CommitResult::Conflict => Outcome::Conflict,
            CommitResult::Unknown(error) => Outcome::Unknown(error),
            CommitResult::Stored {
                header,
                head,
                alone,
            } => {
                hlc::observe(Timestamp::new(header.time_ms, header.tick));
                let header = *header;
                // If it was stored alone, everything else is known here.
                let mut bytes = vec![0; if alone { head } else { 0 }];
                if alone && header.data.is_none() {
                    txn.writes
                        .values()
                        .for_each(|block| bytes.extend_from_slice(block));
                }
                let bytes = bytes.into();
                let frame = Arc::new(Frame {
                    header,
                    head,
                    bytes,
                });
                Outcome::Stored { frame, alone }
            }
        };
        Ok((outcome, reply.hot))
    }

    pub async fn settle(&self, epoch: u64, order: u64) -> Result<(), Refusal> {
        let path = format!("settled?term={}&epoch={epoch}&order={order}", self.term);
        let wait = Duration::from_secs(30);
        let reply = self.call(Method::GET, &path, Bytes::new(), wait).await;
        reply.map(|_| ())
    }
}

/// A turn at the coordinator. It ends when this is dropped.
pub struct Turn {
    pub remote: Arc<Remote>,
    pub id: String,
    keep: JoinHandle<()>,
    /// The coordinator has ended it with a commit.
    spent: bool,
}

impl Turn {
    /// Wait for a turn. Also tells whether nothing was accepted since `base`.
    pub async fn take(remote: &Arc<Remote>, base: &Base) -> Result<(Self, bool), Refusal> {
        let head = TurnHead {
            term: remote.term.clone(),
            hlc: hlc::next(),
            base: *base,
        };
        let body = pack(&head, []);
        let wait = crate::hub::TURN + QUICK;
        let body = remote.call(Method::POST, "turn", body, wait).await?;
        let (reply, _) =
            unpack::<TurnReply>(body).map_err(|error| Refusal::Silent(error.to_string()))?;
        remote.check(&reply.term)?;
        let (owner, path) = (remote.clone(), format!("turn/{}", reply.id));
        let keep = tokio::spawn(async move {
            loop {
                tokio::time::sleep(PATIENCE / 3).await;
                let kept = owner.call(Method::PUT, &path, Bytes::new(), PATIENCE);
                if matches!(kept.await, Err(Refusal::Moved | Refusal::Failed(_))) {
                    return;
                }
            }
        });
        let turn = Self {
            remote: remote.clone(),
            id: reply.id,
            keep,
            spent: false,
        };
        Ok((turn, reply.current))
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.keep.abort();
        if self.spent {
            return;
        }
        let (remote, path) = (self.remote.clone(), format!("turn/{}", self.id));
        // It ends by itself if this does not arrive.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = remote
                    .call(Method::DELETE, &path, Bytes::new(), QUICK)
                    .await;
            });
        }
    }
}
