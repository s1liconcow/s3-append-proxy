//! Run the shared WAL's production router, group commit workers and background
//! compaction in crashable processes over one explicitly scheduled bucket.
mod oracle;
mod store;
mod workload;

use anyhow::{anyhow, ensure, Context as _, Result};
use append_proxy::{
    wal::{Options, Wal},
    AppendService, Config,
};
use axum::{
    body::Body,
    http::{header, Request as HttpRequest},
    Router,
};
use clap::Parser;
use http_body_util::BodyExt;
use oracle::{Ledger, Recorded, Reply, Violation};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, BufRead, Write},
    sync::{Arc, Mutex},
    time::Duration,
};
use store::{is_block, is_root, Bucket, Event, Kind, Move, Mutant, Pending};
use tokio::runtime::{Builder, Runtime};
use tower::ServiceExt;
use verify_async::history::Verdict;
use verify_protocol::{digest, parse_json, Action, ActionKind, Check, Request, Response, VERSION};
use workload::{Aim, Plan, Request as ClientRequest, Workload, COLD};

const TICK: Duration = Duration::from_millis(25);
const STALL: Duration = Duration::from_millis(2_400);
const ATTEMPTS: usize = 6;
const MAX_TIME_MS: u64 = 30_000;
/// Idle time between waves, enough for several maintenance passes.
const IDLE_TICKS: usize = 24;
/// Time that may pass per wave while requests are outstanding. This stays below
/// the I/O deadline, so a slow request alone never fails an operation.
const SLOW_TICKS: usize = 12;
const BEARER: &str = "verification-fixture";

#[derive(Parser)]
struct Args {
    #[arg(long)]
    mutant: Option<Mutant>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Choice {
    Start(usize),
    Storage(u64, Kind, Move),
    Tick,
    Stall,
    Crash(usize),
}

impl Choice {
    fn action(self) -> Action {
        match self {
            Self::Start(id) => Action::new(format!("invoke:{id}"), ActionKind::Workload),
            Self::Storage(ticket, kind, step) => {
                let class = match step {
                    Move::Apply | Move::Deliver => ActionKind::Schedule,
                    Move::Fail | Move::LoseReply => ActionKind::Fault,
                };
                Action::new(format!("s3:{ticket}:{}", step.name()), class)
                    .with("request", json!(kind))
            }
            Self::Tick => Action::new("tick", ActionKind::Time),
            Self::Stall => Action::new("stall", ActionKind::Fault),
            Self::Crash(process) => Action::new(format!("crash:{process}"), ActionKind::Fault),
        }
    }
}

/// One proxy process. Dropping its runtime kills every task at its current
/// await point, as SIGKILL would. All durable state is in the bucket.
struct Process {
    runtime: Runtime,
    router: Arc<Mutex<Option<Router>>>,
}

impl Process {
    fn start(bucket: &Bucket, number: usize, workload: &Workload) -> Result<Self> {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()?;
        let config = Config {
            prefix: "scheduled-wal".into(),
            max_append_bytes: 64,
            prefetch: 2,
            max_attempts: ATTEMPTS,
            io_timeout: Duration::from_millis(400),
            append_timeout: Duration::from_millis(2_000),
            ..Default::default()
        };
        let options = Options {
            flush: Duration::from_millis(5),
            compact_after: 2,
            inline_bytes: workload.inline_bytes,
            maintenance_interval: Duration::from_millis(150),
            retain_records: workload.retain,
            ..Default::default() // one shard
        };
        let service = Arc::new(AppendService::new(Arc::new(bucket.gate(number)), config)?);
        let router = Arc::new(Mutex::new(None));
        let ready = router.clone();
        runtime.spawn(async move {
            // A supervisor restarts a process whose startup requests fail.
            loop {
                if let Ok(wal) = Wal::open(service.clone(), options.clone()).await {
                    *ready.lock().unwrap() = Some(wal.router(Some(BEARER.into()), 32));
                    return;
                }
                tokio::time::sleep(TICK).await;
            }
        });
        Ok(Self { runtime, router })
    }

    fn router(&self) -> Option<Router> {
        self.router.lock().unwrap().clone()
    }

    /// Run until every task waits for storage or time. The yielding main
    /// future keeps the paused clock from advancing on its own.
    fn settle(&self) {
        self.runtime.block_on(async {
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
        });
    }
}

type Visible = Arc<Mutex<Option<Reply>>>;

#[derive(Default)]
struct Client {
    request: Option<ClientRequest>,
    invoked: u64,
    headers_at: Option<u64>,
    visible: Visible,
    recorded: Option<Recorded>,
}

struct World {
    seed: u64,
    clock_ms: u64,
    wave: usize,
    idle_ticks: usize,
    slow_ticks: usize,
    faults: usize,
    crashes: usize,
    last: Value,
    workload: Workload,
    bucket: Bucket,
    processes: BTreeMap<usize, Process>,
    clients: Vec<Client>,
    ledger: Ledger,
    referenced: BTreeSet<String>,
    /// Which process removed each collected block.
    collectors: BTreeMap<String, usize>,
    durability: Option<String>,
    collected: Option<String>,
    /// Steps with a fault, conflict or collection race.
    disturbances: Vec<u64>,
    /// Steps at which a root publication lost its reply.
    ambiguities: Vec<u64>,
    witnesses: BTreeSet<&'static str>,
}

impl World {
    fn new(seed: u64, args: &Args) -> Result<Self> {
        let workload = Workload::new(seed);
        let bucket = Bucket::new(args.mutant);
        let mut processes = BTreeMap::new();
        for number in 0..COLD {
            processes.insert(number, Process::start(&bucket, number, &workload)?);
        }
        let world = Self {
            seed,
            clock_ms: 0,
            wave: 0,
            idle_ticks: 0,
            slow_ticks: 0,
            faults: workload.faults,
            crashes: workload.crashes,
            last: json!({
                "event":"reset", "jobs":workload.jobs, "waves":workload.waves,
                "retain":workload.retain, "inline_bytes":workload.inline_bytes,
                "aim":workload.aim,
            }),
            clients: workload.jobs.iter().map(|_| Client::default()).collect(),
            workload,
            bucket,
            processes,
            ledger: Ledger::default(),
            referenced: BTreeSet::new(),
            collectors: BTreeMap::new(),
            durability: None,
            collected: None,
            disturbances: vec![],
            ambiguities: vec![],
            witnesses: BTreeSet::new(),
        };
        world.settle();
        Ok(world)
    }

    fn settle(&self) {
        for process in self.processes.values() {
            process.settle();
        }
        self.bucket.discard_abandoned();
    }

    fn done(&self) -> bool {
        self.wave == self.workload.waves.len()
    }
    fn auditing(&self) -> bool {
        self.wave + 1 >= self.workload.waves.len()
    }
    fn in_flight(&self) -> impl Iterator<Item = usize> + '_ {
        let live = |c: &Client| c.request.is_some() && c.recorded.is_none();
        (0..self.clients.len()).filter(move |&id| live(&self.clients[id]))
    }

    fn writing(&self, process: usize) -> bool {
        self.in_flight().any(|id| {
            let request = self.clients[id].request.as_ref().unwrap();
            self.workload.jobs[id].process == process && !request.lines().is_empty()
        })
    }

    /// Focus each run's few faults on one kind of storage work.
    fn aimed(&self, p: &Pending) -> bool {
        let background = !self.writing(p.process);
        match self.workload.aim {
            Aim::Any => true,
            Aim::Reads => p.kind == Kind::Get,
            Aim::Commits => p.kind == Kind::Put && !background,
            Aim::Maintenance => {
                matches!(p.kind, Kind::List | Kind::Delete) || (p.kind == Kind::Put && background)
            }
        }
    }

    fn choices(&self) -> Vec<Choice> {
        if self.done() {
            return vec![];
        }
        let mut choices: Vec<_> = self.workload.waves[self.wave]
            .iter()
            .filter(|&&id| {
                let process = self.workload.jobs[id].process;
                self.clients[id].request.is_none()
                    && self
                        .processes
                        .get(&process)
                        .is_some_and(|p| p.router().is_some())
            })
            .map(|&id| Choice::Start(id))
            .collect();
        let pending = self.bucket.pending();
        let mut held = vec![];
        for p in &pending {
            let step = |step| Choice::Storage(p.ticket, p.kind, step);
            if p.abandoned {
                choices.extend([step(Move::Apply), step(Move::Fail)]);
                continue;
            }
            // A stalled client read leaves room for compaction and collection
            // to overtake the view it pinned.
            let choices = if self.workload.aim == Aim::Reads && p.payload {
                &mut held
            } else {
                &mut choices
            };
            choices.push(step(if p.applied {
                Move::Deliver
            } else {
                Move::Apply
            }));
            if self.faults > 0 && self.aimed(p) {
                if !p.applied {
                    choices.push(step(Move::Fail));
                } else if matches!(p.kind, Kind::Put | Kind::Delete) && p.committed {
                    choices.push(step(Move::LoseReply));
                }
            }
        }
        if self.faults > 0 && pending.iter().any(|p| self.aimed(p)) {
            choices.push(Choice::Stall);
        }
        if self.crashes > 0 {
            choices.extend(self.processes.iter().filter_map(|(&n, p)| {
                let target = pending.iter().any(|p| p.process == n && self.aimed(p));
                (p.router().is_some() && target).then_some(Choice::Crash(n))
            }));
        }
        let waiting = choices.is_empty() && pending.is_empty();
        let idle = !self.auditing() && self.idle_ticks < IDLE_TICKS && pending.is_empty();
        let slow = !self.auditing() && self.slow_ticks < SLOW_TICKS && !pending.is_empty();
        let group = self.in_flight().next().is_some() && pending.is_empty();
        if self.clock_ms < MAX_TIME_MS && (waiting || idle || slow || group) {
            choices.push(Choice::Tick);
        }
        if choices.is_empty() {
            choices = held;
        }
        choices
    }

    fn advance(&mut self, duration: Duration) {
        for process in self.processes.values() {
            process.runtime.block_on(tokio::time::advance(duration));
        }
        self.clock_ms += duration.as_millis() as u64;
    }

    fn step(&mut self, choice: Choice, step: u64) -> Result<()> {
        self.last = match choice {
            Choice::Start(id) => self.invoke(id, step),
            Choice::Storage(ticket, _, action) => {
                let event = self.bucket.perform(ticket, action);
                self.observe_storage(&event, action, step);
                json!({"event":"storage", "io":event})
            }
            Choice::Tick => {
                if self.bucket.pending().is_empty() {
                    self.idle_ticks += 1;
                } else {
                    self.slow_ticks += 1;
                }
                self.advance(TICK);
                json!({"event":"advanced_time"})
            }
            Choice::Stall => {
                self.faults -= 1;
                self.disturbances.push(step);
                if self.bucket.pending().iter().any(Pending::root_put) {
                    self.ambiguities.push(step);
                }
                self.advance(STALL);
                json!({"event":"stalled"})
            }
            Choice::Crash(number) => {
                self.crashes -= 1;
                self.crash(number, step);
                let process = Process::start(&self.bucket, number, &self.workload)?;
                self.processes.insert(number, process);
                json!({"event":"crashed", "process":number})
            }
        };
        self.settle();
        self.observe_clients(step);

        let finished = self
            .workload
            .waves
            .get(self.wave)
            .is_some_and(|wave| wave.iter().all(|&id| self.clients[id].recorded.is_some()));
        if finished {
            // Stop both processes before the audit and let the bucket settle.
            if self.wave + 2 == self.workload.waves.len() {
                self.processes.clear();
                self.bucket.discard_abandoned();
                self.faults = 0;
                self.crashes = 0;
                if !self.bucket.pending().is_empty() {
                    return Ok(());
                }
                let cold = Process::start(&self.bucket, COLD, &self.workload)?;
                self.processes.insert(COLD, cold);
                self.settle();
            }
            self.wave += 1;
            self.idle_ticks = 0;
            self.slow_ticks = 0;
        }
        Ok(())
    }

    fn invoke(&mut self, id: usize, step: u64) -> Value {
        let job = &self.workload.jobs[id];
        let request = match &job.plan {
            Plan::Fixed(request) => request.clone(),
            Plan::Retry(original) => self.clients[*original].request.clone().unwrap(),
            Plan::AtTail(request) => self.at_tail(request.clone()),
        };
        let process = &self.processes[&job.process];
        let router = process.router().unwrap();
        let client = &mut self.clients[id];
        client.request = Some(request.clone());
        client.invoked = step;
        let event = json!({"event":"invoked", "operation":id, "request":request});
        process
            .runtime
            .spawn(send(router, request, client.visible.clone()));
        event
    }

    /// Fill in the offset a client would expect from the replies it has seen.
    fn at_tail(&self, mut request: ClientRequest) -> ClientRequest {
        let tail = self
            .clients
            .iter()
            .filter_map(|c| c.recorded.as_ref())
            .filter(|r| r.request.key() == request.key())
            .filter_map(|r| oracle::acks(&r.request, r.reply.as_ref()?))
            .flatten()
            .map(|ack| ack.receipt.total_length)
            .max()
            .unwrap_or(0);
        match &mut request {
            ClientRequest::Append { line, .. } => line.offset = Some(tail),
            ClientRequest::Batch { lines, .. } => lines[0].offset = Some(tail),
            _ => unreachable!("only appends expect an offset"),
        }
        request
    }

    fn crash(&mut self, number: usize, step: u64) {
        self.disturbances.push(step);
        let pending = self.bucket.pending();
        let own = |p: &&Pending| p.process == number;
        let jobs = &self.workload.jobs;
        let victims: Vec<_> = self
            .in_flight()
            .filter(|&id| jobs[id].process == number)
            .collect();
        let writes = self.writing(number);
        for p in pending.iter().filter(own) {
            if p.root_put() && writes {
                self.witnesses.insert(if p.committed {
                    "crashed_after_root_publish"
                } else {
                    "crashed_before_root_publish"
                });
            }
            if (p.block_put() || p.root_put()) && !writes {
                self.witnesses.insert("crashed_during_compaction");
            }
            if p.kind == Kind::Delete {
                self.witnesses.insert("crashed_during_collection");
            }
        }
        self.processes.remove(&number);
        for id in victims {
            let reply = self.clients[id].visible.lock().unwrap().take();
            self.complete(id, step, reply, true);
        }
    }

    fn observe_storage(&mut self, event: &Event, action: Move, step: u64) {
        let exchange = &event.exchange;
        if matches!(action, Move::Fail | Move::LoseReply) && !exchange.abandoned {
            self.faults -= 1;
            self.disturbances.push(step);
        }
        if action == Move::Fail && exchange.root_put() && !exchange.abandoned {
            self.witnesses.insert("failed_before_root_publish");
        }
        if action == Move::Fail && exchange.block_put() && !exchange.abandoned {
            self.witnesses.insert("failed_block_upload");
        }
        if action == Move::LoseReply && exchange.root_put() {
            self.ambiguities.push(step);
            self.witnesses.insert("lost_root_publish_reply");
        }
        if action != Move::Apply {
            return;
        }
        if event.result == "conflict" && exchange.root_put() {
            self.disturbances.push(step);
            self.witnesses.insert(if exchange.abandoned {
                "late_root_publish_was_fenced"
            } else {
                "conditional_root_conflict"
            });
        }
        if event.result == "missing" && is_block(&exchange.path) {
            // Readers tolerate collection by another process. Local readers are
            // pinned, so a process must never remove a block it still needs.
            if self.collectors.get(&exchange.path) != Some(&exchange.process) {
                self.disturbances.push(step);
                self.witnesses.insert("read_raced_collection");
            }
        }
        if !exchange.committed {
            return;
        }
        if exchange.kind == Kind::Delete {
            self.collectors
                .insert(exchange.path.clone(), exchange.process);
            self.witnesses
                .insert(if self.referenced.contains(&exchange.path) {
                    "collected_compacted_block"
                } else {
                    "collected_orphaned_upload"
                });
        }
        if exchange.root_put() && exchange.abandoned {
            self.ambiguities.push(step);
            self.witnesses.insert("root_published_after_abandonment");
        }
        if exchange.root_put()
            && self.in_flight().any(|id| {
                let c = &self.clients[id];
                c.headers_at.is_some() && c.request.as_ref().unwrap().lines().is_empty()
            })
        {
            self.witnesses.insert("publish_overlapped_pinned_reader");
        }
        let reader = self
            .bucket
            .pending()
            .iter()
            .any(|p| p.payload && p.process == exchange.process);
        self.inspect(is_root(&exchange.path), reader);
    }

    /// Decode the bucket after each mutation that took effect.
    fn inspect(&mut self, root_changed: bool, local_reader: bool) {
        let may_publish: Vec<_> = self
            .clients
            .iter()
            .filter(|c| c.recorded.as_ref().is_none_or(Recorded::unresolved))
            .filter_map(|c| c.request.as_ref())
            .collect();
        let state = self.bucket.state();
        match self
            .ledger
            .inspect(&state.objects, self.workload.retain, &may_publish)
        {
            Ok(published) if root_changed => {
                // A block that was ever referenced is no longer an orphan.
                let root = state.objects.iter().find(|(p, _)| is_root(p)).unwrap().1;
                let text = String::from_utf8_lossy(root);
                self.referenced.extend(
                    state
                        .objects
                        .keys()
                        .filter(|p| is_block(p) && text.contains(p.rsplit('-').next().unwrap()))
                        .cloned(),
                );
                let compacted = published.keys == 0 && published.sealed;
                for (seen, name) in [
                    (published.keys > 1, "group_commit_spanned_keys"),
                    (compacted, "compaction_published"),
                    (
                        compacted && local_reader,
                        "compaction_overlapped_local_reader",
                    ),
                    (published.inline, "inline_tail_published"),
                    (published.external, "immutable_block_published"),
                    (published.trimmed, "retention_dropped_records"),
                ] {
                    if seen {
                        self.witnesses.insert(name);
                    }
                }
            }
            Ok(_) => {}
            Err(Violation::Collected(path)) => {
                self.collected.get_or_insert(path);
            }
            Err(Violation::Durability(reason)) => {
                self.durability.get_or_insert(reason);
            }
        }
    }

    fn observe_clients(&mut self, step: u64) {
        let live: Vec<_> = self.in_flight().collect();
        for id in live {
            let visible = self.clients[id].visible.clone();
            let mut slot = visible.lock().unwrap();
            let Some(reply) = slot.as_ref() else { continue };
            self.clients[id].headers_at.get_or_insert(step);
            if reply.complete || reply.interrupted {
                let reply = slot.take();
                drop(slot);
                self.complete(id, step, reply, false);
            }
        }
    }

    fn complete(&mut self, id: usize, step: u64, reply: Option<Reply>, crashed: bool) {
        let client = &self.clients[id];
        let during = |steps: &[u64]| steps.iter().any(|s| (client.invoked..=step).contains(s));
        let recorded = Recorded {
            id,
            request: client.request.clone().unwrap(),
            invoked: client.invoked,
            headers_at: client.headers_at,
            finished: step,
            crashed,
            disturbed: during(&self.disturbances),
            ambiguous: during(&self.ambiguities),
            reply,
        };
        if let Some(reply) = &recorded.reply {
            if let Some(acks) = oracle::acks(&recorded.request, reply) {
                if !acks
                    .iter()
                    .all(|ack| self.ledger.acknowledged(&recorded.request, ack))
                {
                    self.durability
                        .get_or_insert(format!("operation {id} was acknowledged but not stored"));
                }
            }
        }
        self.witness_reply(&recorded);
        self.clients[id].recorded = Some(recorded);
    }

    fn witness_reply(&mut self, op: &Recorded) {
        let Some(reply) = &op.reply else { return };
        let batch = matches!(op.request, ClientRequest::Batch { .. });
        let acks = oracle::acks(&op.request, reply);
        let message = oracle::error(reply).map_or(String::new(), |(_, message)| message);
        let replayed = acks.as_ref().is_some_and(|a| a.iter().all(|a| a.replayed));
        // Only an earlier, identical and unresolved request makes a retry.
        let retried = self
            .clients
            .iter()
            .filter_map(|c| c.recorded.as_ref())
            .any(|r| r.unresolved() && r.request == op.request && r.finished < op.invoked);
        let cold = self.workload.jobs[op.id].process == COLD;
        for (seen, name) in [
            (
                batch && acks.is_some() && !replayed,
                "atomic_batch_committed",
            ),
            (batch && reply.status == 409, "atomic_batch_rejected"),
            (
                message.starts_with("Idempotency-Key is"),
                "conflicting_idempotency_key",
            ),
            (message.starts_with("Append-Offset "), "offset_conflict"),
            (retried && replayed, "ambiguous_retry_recovered_commit"),
            (
                retried && acks.is_some() && !replayed,
                "ambiguous_retry_after_no_commit",
            ),
            (cold && replayed, "receipt_replayed_from_cold_process"),
            (reply.status == 503, "append_outcome_unknown"),
            (reply.status == 416, "unsatisfiable_range"),
        ] {
            if seen {
                self.witnesses.insert(name);
            }
        }
    }

    fn response(&self, request_id: u64) -> Result<Response> {
        let pending = self.bucket.pending();
        let history: Vec<_> = self
            .clients
            .iter()
            .filter_map(|client| client.recorded.as_ref())
            .collect();
        let objects: Vec<_> = {
            let state = self.bucket.state();
            let hash = |b: &bytes::Bytes| digest(&b.to_vec());
            state
                .objects
                .iter()
                .map(|(path, bytes)| Ok((path.clone(), hash(bytes)?)))
                .collect::<Result<_>>()?
        };
        let mut response = Response::new(
            request_id,
            digest(&(
                self.seed,
                self.wave,
                self.clock_ms,
                &pending,
                &objects,
                &history,
                self.faults,
                self.crashes,
            ))?,
        );
        response.enabled = self.choices().into_iter().map(Choice::action).collect();
        response.witnesses = self.witnesses.iter().map(ToString::to_string).collect();
        let check = |id, signature, failure: &Option<String>| match failure {
            None => Check::new(id, true),
            Some(why) => Check::new(id, false)
                .signature(signature)
                .details(json!(why)),
        };
        response.checks = vec![
            check(
                "append.wal.durable",
                "invalid_publication",
                &self.durability,
            ),
            check(
                "append.wal.collection_safe",
                "live_block_collected",
                &self.collected,
            ),
        ];
        let mut observation = json!({
            "last":self.last, "wave":self.wave, "clock_ms":self.clock_ms, "pending":pending,
        });
        if self.done() {
            ensure!(history.len() == self.clients.len(), "sealed a live history");
            match oracle::check(&history, self.workload.retain).map_err(|e| anyhow!(e))? {
                Verdict::Linearizable(order) => {
                    response
                        .checks
                        .push(Check::new("append.wal.linearizable", true));
                    observation["linearization"] =
                        json!(order.iter().map(|&i| history[i].id).collect::<Vec<_>>());
                    response.terminal = true;
                }
                Verdict::NonLinearizable => {
                    response.checks.push(
                        Check::new("append.wal.linearizable", false)
                            .signature("no_sequential_append_history"),
                    );
                    response.terminal = true;
                }
                Verdict::BudgetExhausted => {
                    observation["incomplete"] = json!("linearizability search budget exhausted");
                }
            }
            observation["history"] = json!(history);
        } else if response.enabled.is_empty() {
            observation["incomplete"] = json!("virtual time budget exhausted before settling");
        }
        response.observation = Some(observation);
        Ok(response)
    }
}

async fn send(service: Router, request: ClientRequest, visible: Visible) {
    let route = if matches!(request, ClientRequest::Batch { .. }) {
        "batches"
    } else {
        "objects"
    };
    let mut http = HttpRequest::builder()
        .uri(format!("/v1/{route}/{}", request.key()))
        .header(header::AUTHORIZATION, format!("Bearer {BEARER}"));
    let body = match request {
        ClientRequest::Append { line, .. } => {
            http = http.method("POST").header("idempotency-key", line.id);
            if let Some(offset) = line.offset {
                http = http.header("append-offset", offset);
            }
            Body::from(line.body)
        }
        ClientRequest::Batch { lines, .. } => {
            http = http.method("POST");
            Body::from(json!({ "records": lines }).to_string())
        }
        ClientRequest::Get { range, .. } => {
            if let Some(value) = range.header() {
                http = http.header(header::RANGE, value);
            }
            Body::empty()
        }
        ClientRequest::Head { .. } => {
            http = http.method("HEAD");
            Body::empty()
        }
    };
    let response = service.oneshot(http.body(body).unwrap()).await.unwrap();
    let (head, mut body) = response.into_parts();
    let get = |name: &str| {
        head.headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    *visible.lock().unwrap() = Some(Reply {
        status: head.status.as_u16(),
        length: get("content-length"),
        content_range: get("content-range"),
        start: get("append-start"),
        etag: get("etag"),
        bytes: vec![],
        complete: false,
        interrupted: false,
    });
    while let Some(frame) = body.frame().await {
        let mut slot = visible.lock().unwrap();
        let reply = slot.as_mut().unwrap();
        match frame.map(|f| f.into_data()) {
            Ok(Ok(bytes)) => reply.bytes.extend_from_slice(&bytes),
            Ok(Err(_)) => {}
            Err(_) => {
                reply.interrupted = true;
                return;
            }
        }
    }
    visible.lock().unwrap().as_mut().unwrap().complete = true;
}

fn main() -> Result<()> {
    let args = Args::parse();
    let mut output = io::BufWriter::new(io::stdout().lock());
    let mut world = None::<World>;
    for (expected, line) in io::stdin().lock().lines().enumerate() {
        let request: Request = serde_json::from_value(parse_json(line?.as_bytes())?)?;
        ensure!(
            request.protocol == VERSION && request.request_id == expected as u64,
            "invalid request envelope"
        );
        if request.op == "reset" && expected == 0 && request.action.is_none() {
            let seed = request.seed.context("missing reset seed")?;
            world = Some(World::new(seed, &args)?);
        } else if request.op == "step" && request.seed.is_none() {
            let world = world.as_mut().context("expected initial reset")?;
            let action = request.action.context("missing step action")?;
            let choice = world
                .choices()
                .into_iter()
                .find(|choice| choice.action() == action)
                .context("disabled action")?;
            world.step(choice, request.request_id)?;
        } else {
            return Err(anyhow!("invalid protocol operation"));
        }
        let response = world.as_ref().unwrap().response(request.request_id)?;
        serde_json::to_writer(&mut output, &response)?;
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}
