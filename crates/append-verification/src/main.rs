//! Run the direct-S3 production router and S3 client under explicit scheduling.
mod history;
mod wire;
mod workload;

use anyhow::{anyhow, ensure, Context as _, Result};
use append_proxy::{router, AppendService, Config};
use axum::{
    body::Body,
    http::{header, HeaderMap, Request as HttpRequest},
    Router,
};
use clap::Parser;
use history::{Outcome, Recorded, Reply};
use http_body_util::BodyExt;
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    RetryConfig,
};
use serde_json::{json, Value};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    io::{self, BufRead, Write},
    rc::Rc,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tower::ServiceExt;
use verify_async::{history::Verdict, scheduler::Scheduler};
use verify_protocol::{digest, parse_json, Action, ActionKind, Check, Request, Response, VERSION};
use wire::{Move, Pending, Phase, Resource, Ticket, Wire};
use workload::{Fault, Range, Request as ClientRequest, Workload, CAPACITY};

const TICK: Duration = Duration::from_millis(50);
const MAX_TIME_MS: u64 = 10_000;
const BEARER: &str = "verification-fixture";

#[derive(Parser)]
struct Args {
    /// Remove the manifest PUT precondition at the HTTP boundary.
    #[arg(long)]
    unconditional_manifest: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Choice {
    Start(u64),
    Poll(u64),
    Cancel(u64),
    Storage(Ticket, Move),
    Tick,
}

impl Choice {
    fn action(self) -> Action {
        let (name, kind, operation) = match self {
            Self::Start(id) => ("invoke", ActionKind::Workload, id),
            Self::Poll(id) => ("poll", ActionKind::Schedule, id),
            Self::Cancel(id) => ("cancel", ActionKind::Fault, id),
            Self::Storage(ticket, step) => {
                let kind = match step {
                    Move::Send | Move::Apply | Move::Deliver => ActionKind::Schedule,
                    Move::Fail | Move::LoseReply | Move::HoldReply => ActionKind::Fault,
                };
                return Action::new(
                    format!("s3:{}:{}:{}", ticket.operation, ticket.request, step.name()),
                    kind,
                )
                .with("operation", json!(ticket.operation))
                .with("request", json!(ticket.request))
                .with("stage_action", json!(step.name()));
            }
            Self::Tick => {
                return Action::new("advance_time", ActionKind::Time)
                    .with("ms", json!(TICK.as_millis()))
            }
        };
        Action::new(format!("{name}:{operation}"), kind).with("operation", json!(operation))
    }
}

type Visible = Rc<RefCell<Option<Reply>>>;

#[derive(Default)]
struct Client {
    invoked: Option<u64>,
    headers_at: Option<u64>,
    visible: Visible,
    recorded: Option<Recorded>,
}

struct World {
    seed: u64,
    clock_ms: u64,
    wave: usize,
    last: Value,
    workload: Workload,
    wire: Wire,
    scheduler: Scheduler<Reply>,
    clients: Vec<Client>,
    instances: [Router; 2],
    faults: BTreeSet<u64>,
    lost_replies: BTreeSet<u64>,
    witnesses: BTreeSet<&'static str>,
}

impl World {
    fn new(seed: u64, args: &Args) -> Result<Self> {
        let workload = Workload::new(seed);
        let wire = Wire::new(args.unconditional_manifest);
        let config = Config {
            prefix: wire::PREFIX.into(),
            max_entries: CAPACITY,
            max_append_bytes: 64,
            max_manifest_bytes: 16 * 1024,
            prefetch: 3,
            max_attempts: if workload.contention { 4 } else { 1 },
            io_timeout: Duration::from_millis(350),
            append_timeout: Duration::from_millis(if workload.deadline { 150 } else { 2_000 }),
        };
        let instance = || -> Result<Router> {
            let store = AmazonS3Builder::new()
                .with_bucket_name(wire::BUCKET)
                .with_region("us-east-1")
                .with_access_key_id("fixture-access")
                .with_secret_access_key("fixture-secret")
                .with_endpoint("https://scheduled.invalid")
                .with_virtual_hosted_style_request(false)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(RetryConfig {
                    max_retries: 1,
                    // The first SDK backoff is fixed. The connection has no
                    // wall time, so use the outer service's virtual deadlines.
                    retry_timeout: Duration::MAX,
                    ..Default::default()
                })
                .with_http_connector(wire.clone())
                .build()?;
            let service = AppendService::new(Arc::new(store), config.clone())?;
            Ok(router(Arc::new(service), Some(BEARER.into()), 16))
        };
        let instances = [instance()?, instance()?];
        let clients = (0..workload.jobs.len())
            .map(|_| Client::default())
            .collect();
        Ok(Self {
            seed,
            clock_ms: 0,
            wave: 0,
            last: json!({"event":"reset", "jobs":workload.jobs, "waves":workload.waves}),
            workload,
            wire,
            scheduler: Scheduler::new()?,
            clients,
            instances,
            faults: BTreeSet::new(),
            lost_replies: BTreeSet::new(),
            witnesses: BTreeSet::new(),
        })
    }

    fn choices(&self, pending: &[Pending]) -> Vec<Choice> {
        let Some(wave) = self.workload.waves.get(self.wave) else {
            return Vec::new();
        };
        let mut choices: Vec<_> = wave
            .iter()
            .filter(|&&id| self.clients[id as usize].invoked.is_none())
            .map(|&id| Choice::Start(id))
            .collect();
        if !choices.is_empty() {
            return choices;
        }
        choices.extend(self.scheduler.runnable().map(Choice::Poll));
        for exchange in pending {
            let action = self.storage_choices(exchange);
            for choice in action {
                if !choices.contains(&choice) {
                    choices.push(choice);
                }
            }
        }
        if choices.is_empty() && self.clock_ms < MAX_TIME_MS {
            choices.push(Choice::Tick);
        }
        choices
    }

    fn storage_choices(&self, exchange: &Pending) -> Vec<Choice> {
        let id = exchange.ticket.operation;
        let storage = |action| Choice::Storage(exchange.ticket, action);
        let fault = self.workload.jobs[id as usize].fault;
        if exchange.abandoned {
            return vec![storage(Move::Apply), storage(Move::Fail)];
        }
        if fault == Fault::CancelReader && !exchange.put && exchange.resource == Resource::Segment {
            return vec![Choice::Cancel(id)];
        }
        if exchange.manifest_put() {
            match (fault, exchange.phase, exchange.committed) {
                (Fault::Before, Phase::BeforeSend, _) | (Fault::During, Phase::Transfer, _) => {
                    return vec![storage(Move::Fail)];
                }
                (Fault::LoseReply, Phase::Reply, true) => return vec![storage(Move::LoseReply)],
                (Fault::Deadline, Phase::Reply, true) => return vec![storage(Move::HoldReply)],
                (Fault::CancelDuring, Phase::Transfer, _)
                | (Fault::CancelAfter, Phase::Reply, true) => {
                    return vec![Choice::Cancel(id)];
                }
                _ => {}
            }
        }
        if fault == Fault::LoseReply
            && (self.seed / 8).is_multiple_of(2)
            && !exchange.put
            && exchange.resource == Resource::Manifest
            && exchange.phase == Phase::BeforeSend
            && self.wire.state().has_committed(id)
        {
            return vec![storage(Move::Fail)];
        }

        let mut choices = match exchange.phase {
            Phase::BeforeSend => vec![storage(Move::Send)],
            Phase::Transfer => vec![storage(Move::Apply)],
            Phase::Reply => vec![storage(Move::Deliver)],
            Phase::Held => vec![],
        };
        if fault == Fault::Explore && !self.faults.contains(&id) {
            match exchange.phase {
                Phase::BeforeSend | Phase::Transfer => choices.push(storage(Move::Fail)),
                Phase::Reply if exchange.manifest_put() && exchange.committed => {
                    choices.push(storage(Move::LoseReply));
                }
                _ => {}
            }
        }
        choices
    }

    fn job(&self, id: u64) -> &ClientRequest {
        &self.workload.jobs[id as usize].request
    }

    fn step(&mut self, choice: Choice, step: u64) {
        self.last = match choice {
            Choice::Start(id) => {
                let job = &self.workload.jobs[id as usize];
                let client = &mut self.clients[id as usize];
                client.invoked = Some(step);
                self.scheduler.start(
                    id,
                    wire::OPERATION.scope(
                        id,
                        send(
                            self.instances[job.instance].clone(),
                            job.request.clone(),
                            client.visible.clone(),
                        ),
                    ),
                );
                json!({"event":"invoked", "operation":id})
            }
            Choice::Poll(id) => {
                let result = self.scheduler.poll(id);
                let client = &mut self.clients[id as usize];
                if result.is_ready() || client.visible.borrow().is_some() {
                    client.headers_at.get_or_insert(step);
                }
                if let Poll::Ready(reply) = result {
                    self.observe_reply(id, &reply);
                    self.complete(id, step, Outcome::Response { reply })
                } else {
                    json!({"event":"pending", "operation":id})
                }
            }
            Choice::Cancel(id) => {
                assert!(self.scheduler.cancel(id));
                let fault = self.workload.jobs[id as usize].fault;
                self.witnesses.insert(match fault {
                    Fault::CancelDuring => "cancelled_inflight_manifest_put",
                    Fault::CancelAfter => "cancelled_after_manifest_publish",
                    Fault::CancelReader => "cancelled_streaming_read",
                    _ => unreachable!("no cancellation is enabled for this operation"),
                });
                let visible = self.clients[id as usize].visible.borrow_mut().take();
                self.complete(id, step, Outcome::Cancelled { visible })
            }
            Choice::Storage(ticket, action) => {
                let event = self.wire.state().perform(ticket, action, step);
                self.observe_storage(&event, action);
                json!({"event":"storage", "io":event})
            }
            Choice::Tick => {
                self.scheduler.advance(TICK);
                self.clock_ms += TICK.as_millis() as u64;
                json!({"event":"advanced_time"})
            }
        };

        self.wire.state().discard_abandoned();
        if let Some(wave) = self.workload.waves.get(self.wave) {
            // Retried requests may race an abandoned PUT from a previous wave.
            // Final audit operations start only after remote writes have settled.
            let before_audit_or_end = self.wave + 2 >= self.workload.waves.len();
            if wave
                .iter()
                .all(|&id| self.clients[id as usize].recorded.is_some())
                && (!before_audit_or_end || self.wire.state().pending().is_empty())
            {
                self.wave += 1;
            }
        }
        let pending = self.wire.state().pending();
        if pending.iter().enumerate().any(|(i, first)| {
            first.manifest_put()
                && pending[..i].iter().any(|second| {
                    let a = &self.workload.jobs[first.ticket.operation as usize];
                    let b = &self.workload.jobs[second.ticket.operation as usize];
                    second.manifest_put()
                        && a.instance != b.instance
                        && a.request.key() == b.request.key()
                })
        }) {
            self.witnesses
                .insert("concurrent_manifest_writes_across_instances");
        }
        if pending.iter().enumerate().any(|(i, first)| {
            matches!(self.job(first.ticket.operation), ClientRequest::Get { .. })
                && pending[..i].iter().any(|second| {
                    first.ticket.operation != second.ticket.operation
                        && matches!(self.job(second.ticket.operation), ClientRequest::Get { .. })
                        && self.job(first.ticket.operation).key()
                            == self.job(second.ticket.operation).key()
                })
        }) {
            self.witnesses.insert("concurrent_storage_reads");
        }
    }

    fn complete(&mut self, id: u64, finished: u64, outcome: Outcome) -> Value {
        let client = &mut self.clients[id as usize];
        let recorded = Recorded {
            id,
            request: self.workload.jobs[id as usize].request.clone(),
            invoked: client.invoked.unwrap(),
            headers_at: client.headers_at,
            finished,
            outcome,
        };
        let event = json!({"event":"completed", "operation":id, "outcome":recorded.outcome});
        client.recorded = Some(recorded);
        event
    }

    fn observe_storage(&mut self, event: &wire::Event, action: Move) {
        let exchange = &event.exchange;
        let owner = exchange.ticket.operation;
        if matches!(action, Move::Fail | Move::HoldReply | Move::LoseReply) {
            self.faults.insert(owner);
        }
        if !exchange.manifest_put() {
            return;
        }
        if exchange.committed && matches!(action, Move::HoldReply | Move::LoseReply) {
            self.lost_replies.insert(owner);
        }
        if let Some(witness) = match (action, exchange.phase) {
            (Move::Fail, Phase::BeforeSend) => Some("failed_before_manifest_publish"),
            (Move::Fail, Phase::Transfer) if exchange.transferred > 0 && !exchange.abandoned => {
                Some("failed_during_manifest_upload")
            }
            (Move::LoseReply, _) => Some("lost_manifest_commit_reply"),
            _ => None,
        } {
            self.witnesses.insert(witness);
        }
        if action == Move::Apply && exchange.committed {
            if exchange.abandoned {
                self.witnesses
                    .insert("manifest_published_after_cancellation");
            }
            if self.wire.state().pending().iter().any(|other| {
                !other.put
                    && other.resource == Resource::Segment
                    && self.job(other.ticket.operation).key() == self.job(owner).key()
            }) {
                self.witnesses.insert("reader_overlapped_manifest_publish");
            }
        }
        if event.status == Some(412) {
            self.faults.insert(owner);
            self.witnesses.insert("conditional_manifest_conflict");
        }
    }

    fn observe_reply(&mut self, id: u64, reply: &Reply) {
        if let Some(witness) = match (reply.status, history::error(reply)) {
            (409, Some((_, reason))) if reason.starts_with("Idempotency-Key is already bound") => {
                Some("conflicting_idempotency_key")
            }
            (409, Some((_, reason))) if reason.starts_with("Append-Offset ") => {
                Some("offset_conflict")
            }
            (507, _) => Some("manifest_capacity_exhausted"),
            (503, _) if self.workload.jobs[id as usize].fault == Fault::Deadline => {
                Some("append_deadline_after_manifest_publish")
            }
            (206, _)
                if matches!(
                    self.job(id),
                    ClientRequest::Get {
                        range: Range::Closed { .. },
                        ..
                    }
                ) && reply.complete
                    && matches!(self.job(0), ClientRequest::Post(base) if reply.bytes.len() + 1 > base.body.len()) =>
            {
                Some("range_crossed_segments")
            }
            _ => None,
        } {
            self.witnesses.insert(witness);
        }
        let ClientRequest::Post(intent) = self.job(id) else {
            return;
        };
        let original_receipt = matches!(self.job(0), ClientRequest::Post(base) if base == intent);
        let original = self
            .clients
            .iter()
            .filter_map(|client| client.recorded.as_ref())
            .find(|record| {
                matches!(&record.request, ClientRequest::Post(previous) if previous == intent)
                    && record.finished < self.clients[id as usize].invoked.unwrap()
                    && matches!(
                        &record.outcome,
                        Outcome::Cancelled { .. }
                            | Outcome::Response {
                                reply: Reply { status: 503, .. }
                            }
                    )
            });
        if let Some(original) = original {
            let committed = self.wire.state().has_committed(original.id);
            if reply.status == 200 && committed {
                self.witnesses.insert("ambiguous_retry_recovered_commit");
            }
            if reply.status == 201 && !committed {
                self.witnesses.insert("ambiguous_retry_after_no_commit");
            }
        }
        if reply.status == 200
            && self.workload.jobs[id as usize].fault == Fault::LoseReply
            && self.wire.state().has_committed(id)
        {
            self.witnesses.insert("lost_reply_resolved_within_append");
        }
        if reply.status == 200
            && self.witnesses.contains("manifest_capacity_exhausted")
            && original_receipt
        {
            self.witnesses
                .insert("original_receipt_replayed_at_capacity");
        }
    }

    fn response(&self, request_id: u64) -> Result<Response> {
        let wire = self.wire.state();
        let pending = wire.pending();
        let history: Vec<_> = self
            .clients
            .iter()
            .filter_map(|client| client.recorded.as_ref())
            .collect();
        let mut response = Response::new(
            request_id,
            digest(&(
                self.seed,
                self.wave,
                self.clock_ms,
                &pending,
                &wire.publications,
                &history,
                &self.faults,
                &self.lost_replies,
                self.scheduler.runnable().collect::<Vec<_>>(),
            ))?,
        );
        drop(wire);
        response.enabled = self
            .choices(&pending)
            .into_iter()
            .map(Choice::action)
            .collect();
        response.witnesses = self.witnesses.iter().map(ToString::to_string).collect();
        let mut observation = json!({
            "last":self.last, "wave":self.wave, "clock_ms":self.clock_ms, "pending":pending,
        });
        if self.wave == self.workload.waves.len() {
            let wire = self.wire.state();
            ensure!(
                pending.is_empty() && history.len() == self.clients.len(),
                "attempted to seal a live history"
            );
            let checked = history::check(
                &history,
                &wire.publications,
                &self.faults,
                &self.lost_replies,
            )
            .map_err(|e| anyhow!(e))?;
            observation["history"] = json!(history);
            observation["publications"] = json!(wire.publications);
            match checked.verdict {
                Verdict::Linearizable(order) => {
                    response
                        .checks
                        .push(Check::new("append.service.linearizable", true));
                    observation["linearization"] =
                        json!(order.into_iter().map(|i| history[i].id).collect::<Vec<_>>());
                    response.terminal = true;
                }
                Verdict::NonLinearizable => {
                    response.checks.push(
                        Check::new("append.service.linearizable", false)
                            .signature("no_sequential_append_history"),
                    );
                    response.terminal = true;
                }
                Verdict::BudgetExhausted => {
                    observation["incomplete"] = json!("linearizability search budget exhausted");
                }
            }
            let durable = Check::new("append.service.durable", checked.durability_error.is_none());
            response.checks.push(match checked.durability_error {
                Some(reason) => durable
                    .signature("invalid_publication")
                    .details(json!(reason)),
                None => durable,
            });
        }
        if !response.terminal && response.enabled.is_empty() && self.clock_ms >= MAX_TIME_MS {
            observation["incomplete"] =
                json!("virtual time budget exhausted before all work settled");
        }
        response.observation = Some(observation);
        Ok(response)
    }
}

async fn send(service: Router, request: ClientRequest, visible: Visible) -> Reply {
    let path = format!("/v1/objects/{}", request.key());
    let mut http = HttpRequest::builder()
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {BEARER}"));
    let body = match request {
        ClientRequest::Post(intent) => {
            http = http.method("POST").header("idempotency-key", intent.id);
            if let Some(offset) = intent.offset {
                http = http.header("append-offset", offset);
            }
            Body::from(intent.body)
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
    let get = |key: header::HeaderName, headers: &HeaderMap| {
        headers
            .get(key)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    *visible.borrow_mut() = Some(Reply {
        status: head.status.as_u16(),
        length: get(header::CONTENT_LENGTH, &head.headers),
        content_range: get(header::CONTENT_RANGE, &head.headers),
        etag: get(header::ETAG, &head.headers),
        bytes: Vec::new(),
        complete: false,
    });
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            return visible.borrow_mut().take().unwrap();
        };
        if let Ok(bytes) = frame.into_data() {
            visible
                .borrow_mut()
                .as_mut()
                .unwrap()
                .bytes
                .extend_from_slice(&bytes);
        }
    }
    let mut reply = visible.borrow_mut().take().unwrap();
    reply.complete = true;
    reply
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
        // The toolbox launches a fresh process per run and replay. The
        // production retry jitter also starts fresh in each process.
        if request.op == "reset" && expected == 0 && request.action.is_none() {
            world = Some(World::new(
                request.seed.context("missing reset seed")?,
                &args,
            )?);
        } else if request.op == "step" && request.seed.is_none() {
            let world = world.as_mut().context("expected initial reset")?;
            let action = request.action.context("missing step action")?;
            let pending = world.wire.state().pending();
            let choice = world
                .choices(&pending)
                .into_iter()
                .find(|choice| choice.action() == action)
                .context("disabled action")?;
            world.step(choice, request.request_id);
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
