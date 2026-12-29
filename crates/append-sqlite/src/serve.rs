//! The coordinator: puts the transactions of many processes in order, and stores them
//! together. It keeps nothing that would be missed. If it stops, the others go on alone.
use crate::{
    extension::local,
    hlc, host,
    hub::{Hub, Outcome, Turn},
    journal::{unique, Lease},
    map::Blocks,
    remote::{
        pack, pack_view, unpack, CommitHead, CommitReply, CommitResult, Refusal, TurnHead,
        TurnReply, ViewHead, LIMIT, PATIENCE,
    },
    vfs::{Coordination, Options},
    AppendClient,
};
use anyhow::{bail, ensure, Result};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Router,
};
use bytes::Bytes;
use futures::{
    future::{BoxFuture, Shared},
    FutureExt,
};
use std::{
    collections::HashMap,
    future::{Future, IntoFuture},
    net::{IpAddr, Ipv4Addr},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet, time::sleep};

/// How often to look whether a database that another process has taken is free again.
const LOOK: Duration = Duration::from_secs(2);
/// How long the outcome of a transaction is known to those who ask again.
const REMEMBER: Duration = Duration::from_secs(60);

/// The lease of a client that coordinates. After a crash of it, commits wait this long.
const LEASE: Duration = Duration::from_secs(3);
/// It stops if no other process has asked for anything for this long.
const QUIET: Duration = Duration::from_secs(30);

type Reply = Result<Bytes, Error>;
/// The outcome of a transaction, for everyone who asks.
type Commit = Shared<BoxFuture<'static, Reply>>;

struct Database {
    hub: Arc<Hub>,
    /// Turns of other processes, until when they last asked for.
    turns: Mutex<HashMap<String, (Turn, Instant)>>,
    commits: Mutex<HashMap<String, (Instant, Commit)>>,
    /// When another process last asked for something.
    heard: Mutex<Instant>,
}

impl Database {
    fn new(hub: Arc<Hub>) -> Arc<Self> {
        Arc::new(Self {
            hub,
            turns: Mutex::default(),
            commits: Mutex::default(),
            heard: Mutex::new(Instant::now()),
        })
    }

    /// End forgotten turns, and forget old outcomes.
    fn tidy(&self) {
        let now = Instant::now();
        lock(&self.turns).retain(|_, (_, until)| *until > now);
        lock(&self.commits)
            .retain(|_, (started, reply)| started.elapsed() < REMEMBER || reply.peek().is_none());
    }
}

type Databases = Arc<HashMap<String, Arc<Database>>>;

#[derive(Clone, Debug)]
struct Error(StatusCode, String);

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
    }
}

impl From<Refusal> for Error {
    fn from(refusal: Refusal) -> Self {
        let status = match refusal {
            Refusal::Moved => StatusCode::MISDIRECTED_REQUEST,
            Refusal::Busy | Refusal::Silent(_) => StatusCode::SERVICE_UNAVAILABLE,
            Refusal::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(status, refusal.to_string())
    }
}

fn invalid(error: anyhow::Error) -> Error {
    Error(StatusCode::BAD_REQUEST, format!("{error:#}"))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How to coordinate databases.
pub struct Coordinator {
    /// Address at which other processes reach this one.
    pub url: String,
    /// Those who cannot reach it have to wait for this long before they may commit.
    pub lease: Duration,
    /// Token that others have to send. It must be the one of the append service.
    pub token: Option<String>,
    pub options: Options,
}

impl Coordinator {
    /// Coordinate these databases until `stop`.
    pub async fn run(
        self,
        client: AppendClient,
        names: &[String],
        listener: TcpListener,
        stop: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        let ms = self.lease.as_millis() as u64;
        ensure!(ms >= 1000, "a lease must be at least 1s");
        ensure!(!names.is_empty(), "name the databases to coordinate");
        let mut databases = HashMap::new();
        let mut options = self.options;
        options.coordination = Coordination::Standalone;
        for name in names {
            crate::upkeep::check_name(name)?;
            let Some(hub) = Hub::open(&client, name, &options).await? else {
                bail!("there is no database {name}");
            };
            databases.insert(name.clone(), Database::new(hub));
        }
        let databases: Databases = Arc::new(databases);
        let mut tasks = JoinSet::new();
        for (name, database) in databases.iter() {
            let (name, database, url) = (name.clone(), database.clone(), self.url.clone());
            tasks.spawn(async move { tend(&name, &database, &url, ms).await });
        }
        let token = self.token.map(|token| Arc::new(format!("Bearer {token}")));
        let app = router(databases.clone(), token);
        let (stopping, stopped) = tokio::sync::watch::channel(false);
        let mut wait = stopped.clone();
        let mut server = tokio::spawn(
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { drop(wait.changed().await) })
                .into_future(),
        );
        tokio::select! {
            result = &mut server => result??,
            () = stop => {}
        }
        tasks.shutdown().await;
        for database in databases.values() {
            lock(&database.turns).clear();
            database.hub.release().await?;
        }
        let _ = stopping.send(true);
        // Idle connections of clients must not keep this process.
        let _ = tokio::time::timeout(Duration::from_secs(1), &mut server).await;
        server.abort();
        for database in databases.values() {
            database.hub.close().await;
        }
        Ok(())
    }
}

fn router(databases: Databases, token: Option<Arc<String>>) -> Router {
    Router::new()
        .route("/v1/databases/{name}/holder", get(holder))
        .route("/v1/databases/{name}/view", get(view))
        .route("/v1/databases/{name}/turn", post(turn))
        .route("/v1/databases/{name}/turn/{id}", put(keep).delete(end))
        .route("/v1/databases/{name}/commit", post(commit))
        .route("/v1/databases/{name}/settled", get(settled))
        .layer(DefaultBodyLimit::max(LIMIT))
        .layer(middleware::from_fn_with_state(token, authorize))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(databases)
}

/// Coordinate the database of a client for others, until `stop` or until nobody else
/// needs it. The returned future is boxed because it can lead to itself again.
pub fn lead(
    hub: Arc<Hub>,
    listen: Option<IpAddr>,
    stop: oneshot::Receiver<()>,
) -> BoxFuture<'static, ()> {
    async move {
        let name = hub.name.clone();
        if let Err(error) = lead_with(hub, listen, stop).await {
            eprintln!("append-sqlite: coordination of {name}: {error:#}");
        }
    }
    .boxed()
}

async fn lead_with(
    hub: Arc<Hub>,
    listen: Option<IpAddr>,
    mut stop: oneshot::Receiver<()>,
) -> Result<()> {
    let address = listen.unwrap_or(Ipv4Addr::LOCALHOST.into());
    let listener = TcpListener::bind((address, 0)).await?;
    let lease = Lease {
        url: format!("http://{}", listener.local_addr()?),
        term: unique(),
        ms: LEASE.as_millis() as u64,
        host: listen.is_none().then(|| host::here().to_owned()),
        client: true,
        doubt: 0,
    };
    let database = Database::new(hub.clone());
    let databases = Arc::new(HashMap::from([(hub.name.clone(), database.clone())]));
    let (stopping, stopped) = oneshot::channel::<()>();
    let mut server = tokio::spawn(
        axum::serve(listener, router(databases, None))
            .with_graceful_shutdown(async move { drop(stopped.await) })
            .into_future(),
    );
    let claimed = hub.claim(lease).await;
    if matches!(claimed, Ok(true)) {
        while lock(&database.heard).elapsed() < QUIET {
            tokio::select! {
                _ = &mut stop => break,
                () = hub.until(|tip| tip.leaves().then_some(())) => break,
                () = sleep(PATIENCE / 6) => database.tidy(),
            }
        }
    }
    lock(&database.turns).clear();
    let released = hub.release().await;
    drop(stopping);
    let _ = tokio::time::timeout(Duration::from_secs(1), &mut server).await;
    server.abort();
    claimed?;
    released
}

/// Take the database whenever nobody else coordinates it, and end forgotten turns.
async fn tend(name: &str, database: &Database, url: &str, ms: u64) {
    let hub = &database.hub;
    let mut looked: Option<Instant> = None;
    loop {
        if looked.is_none_or(|looked| looked.elapsed() > LOOK) {
            let had = hub.term();
            let lease = Lease {
                url: url.to_owned(),
                term: unique(),
                ms,
                host: local(url).then(|| host::here().to_owned()),
                client: false,
                doubt: 0,
            };
            match hub.claim(lease).await {
                Ok(true) if hub.term() != had => println!("{name}: coordinating"),
                Ok(_) => {}
                Err(error) => eprintln!("{name}: {error:#}"),
            }
            looked = Some(Instant::now());
        }
        sleep(PATIENCE / 6).await;
        database.tidy();
    }
}

async fn authorize(
    State(token): State<Option<Arc<String>>>,
    request: Request,
    next: Next,
) -> Response {
    if let Some(token) = token {
        let sent = request.headers().get(AUTHORIZATION);
        let sent = sent.map(|value| value.as_bytes()).unwrap_or_default();
        // Takes the same time wherever they differ.
        let differs = sent
            .iter()
            .zip(token.as_bytes())
            .fold(0, |d, (a, b)| d | (a ^ b));
        if sent.len() != token.len() || differs != 0 {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }
    next.run(request).await
}

fn find(databases: &Databases, name: &str) -> Result<Arc<Database>, Error> {
    let database = databases.get(name).cloned();
    database.ok_or_else(|| Refusal::Moved.into())
}

/// Find a database if this is its coordinator under this lease.
fn led(databases: &Databases, name: &str, term: &str) -> Result<Arc<Database>, Error> {
    let database = find(databases, name)?;
    *lock(&database.heard) = Instant::now();
    match database.hub.term().is_some_and(|held| held == term) {
        true => Ok(database),
        false => Err(Refusal::Moved.into()),
    }
}

#[derive(serde::Deserialize)]
struct Asked {
    term: String,
    #[serde(default)]
    after: u64,
    turn: Option<String>,
    #[serde(default)]
    epoch: u64,
    #[serde(default)]
    order: u64,
}

async fn holder(
    State(databases): State<Databases>,
    Path(name): Path<String>,
    Query(asked): Query<Asked>,
) -> Result<String, Error> {
    led(&databases, &name, &asked.term)?;
    Ok(asked.term)
}

async fn view(
    State(databases): State<Databases>,
    Path(name): Path<String>,
    Query(asked): Query<Asked>,
) -> Reply {
    let database = led(&databases, &name, &asked.term)?;
    let hub = &database.hub;
    hub.assure().await?;
    if hub.tip().state.seq < asked.after {
        // Someone else has committed, so this may not be the coordinator any more.
        hub.refresh().await.map_err(invalid)?;
        hub.hold().await?;
    }
    let snapshot = match asked.turn {
        Some(id) => {
            let turn = lock(&database.turns).remove(&id);
            let Some((turn, until)) = turn else {
                return Err(Refusal::Busy.into());
            };
            let snapshot = hub.speculate(&turn).await.map_err(invalid);
            lock(&database.turns).insert(id, (turn, until.max(Instant::now() + PATIENCE)));
            snapshot?
        }
        None => hub.snapshot(),
    };
    let tip = hub.tip();
    let term = asked.term;
    let (seq, after) = (snapshot.state.seq, asked.after.min(snapshot.state.seq));
    let first = tip.ring.front().map_or(seq, |frame| frame.header.seq);
    if first > after {
        drop(tip);
        return Err(Error(
            StatusCode::BAD_REQUEST,
            "that is too long ago".into(),
        ));
    }
    let frames = tip.ring.iter().skip((after - first) as usize);
    let frames: Vec<_> = frames.take((seq - after) as usize).cloned().collect();
    let hot = tip.heated();
    drop(tip);
    let head = ViewHead {
        term,
        hlc: hlc::next(),
        hot,
        seq,
        after,
        frames: 0,
        accepted: snapshot.base.accepted,
        size: snapshot.size,
        layer: Vec::new(),
    };
    Ok(pack_view(head, &frames, &snapshot.layer))
}

async fn turn(State(databases): State<Databases>, Path(name): Path<String>, body: Bytes) -> Reply {
    let (head, _) = unpack::<TurnHead>(body).map_err(invalid)?;
    let database = led(&databases, &name, &head.term)?;
    hlc::observe(head.hlc);
    let turn = database.hub.turn(&head.base).await;
    let (turn, current) = turn.ok_or(Refusal::Busy)?;
    let id = unique();
    let until = Instant::now() + PATIENCE;
    lock(&database.turns).insert(id.clone(), (turn, until));
    let term = head.term;
    Ok(pack(&TurnReply { term, id, current }, []))
}

async fn keep(
    State(databases): State<Databases>,
    Path((name, id)): Path<(String, String)>,
) -> Result<(), Error> {
    let database = find(&databases, &name)?;
    let mut turns = lock(&database.turns);
    // It can be in use just now.
    if let Some(turn) = turns.get_mut(&id) {
        turn.1 = Instant::now() + PATIENCE;
    }
    Ok(())
}

async fn end(
    State(databases): State<Databases>,
    Path((name, id)): Path<(String, String)>,
) -> Result<(), Error> {
    lock(&find(&databases, &name)?.turns).remove(&id);
    Ok(())
}

async fn commit(
    State(databases): State<Databases>,
    Path(name): Path<String>,
    body: Bytes,
) -> Reply {
    let (head, blocks) = unpack::<CommitHead>(body).map_err(invalid)?;
    let database = led(&databases, &name, &head.term)?;
    hlc::observe(head.hlc);
    let id = head.id.clone();
    let reply = {
        let mut commits = lock(&database.commits);
        let reply = commits.get(&id).map(|(_, reply)| reply.clone());
        reply.unwrap_or_else(|| {
            let hub = database.hub.clone();
            let turn = head.turn.as_ref();
            let turn = turn.and_then(|id| lock(&database.turns).remove(id));
            // Goes on if the client stops waiting, and is there when it asks again.
            let task = tokio::spawn(store(hub, head, blocks, turn.map(|turn| turn.0)));
            let reply = async move {
                // This process is ending. The client has to find out what is stored.
                let failed = StatusCode::BAD_GATEWAY;
                task.await
                    .unwrap_or_else(|error| Err(Error(failed, error.to_string())))
            };
            let reply = reply.boxed().shared();
            commits.insert(id, (Instant::now(), reply.clone()));
            reply
        })
    };
    reply.await
}

async fn store(hub: Arc<Hub>, head: CommitHead, blocks: Bytes, turn: Option<Turn>) -> Reply {
    let term = head.term.clone();
    let writes = Blocks::from_runs(&head.writes);
    if writes.iter().next().is_none() && !head.pages {
        return Err(invalid(anyhow::anyhow!("nothing to commit")));
    }
    let txn = head.txn(&blocks).map_err(invalid)?;
    let result = match hub.accept(txn, turn, Some(&term)).await {
        Outcome::Stored { frame, alone } => CommitResult::Stored {
            header: Box::new(frame.header.clone()),
            head: frame.head,
            alone,
        },
        Outcome::Conflict => CommitResult::Conflict,
        Outcome::Moved => return Err(Refusal::Moved.into()),
        Outcome::Unknown(error) => CommitResult::Unknown(error),
    };
    let hot = hub.tip().heated();
    Ok(pack(&CommitReply { term, hot, result }, []))
}

async fn settled(
    State(databases): State<Databases>,
    Path(name): Path<String>,
    Query(asked): Query<Asked>,
) -> Result<(), Error> {
    let database = led(&databases, &name, &asked.term)?;
    let base = crate::hub::Base {
        seq: 0,
        accepted: Some((asked.epoch, asked.order)),
    };
    let lost = |error: anyhow::Error| Refusal::Failed(error.to_string());
    Ok(database.hub.settle(None, &base).await.map_err(lost)?)
}
