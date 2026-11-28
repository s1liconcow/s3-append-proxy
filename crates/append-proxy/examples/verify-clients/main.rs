//! Transaction-level schedule exploration through the public clients and HTTP router.
mod clients;
mod oracle;

use anyhow::{ensure, Context, Result};
use append_proxy::{router, AppendService, Config};
use axum::{
    extract::Request as HttpRequest,
    http::{Method, StatusCode, Uri},
    middleware::{self, Next},
    response::IntoResponse,
};
use clap::Parser;
use clients::{Handle, LOG, TOKEN};
use object_store::memory::InMemory;
use oracle::{Catalog, Job, View, ROUNDS, WRITERS};
use s3_proxy_client::btree::Error;
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeSet,
    io::{self, Write},
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::Notify};
use verify_protocol::{digest, parse_json, Action, ActionKind, Check, Request, Response, VERSION};

#[derive(Parser)]
struct Args {
    /// Seed a stale-write defect at the HTTP boundary.
    #[arg(long)]
    omit_append_offset: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Commit,
    Abort,
    FailBefore,
    LoseReply,
    Retry,
    Rebase,
    Race,
}

#[derive(Clone, Copy)]
struct Choice {
    op: Op,
    writer: usize,
}

impl Choice {
    fn action(self, round: u8) -> Action {
        let (name, kind) = match self.op {
            Op::Commit => ("commit", ActionKind::Schedule),
            Op::Abort => ("drop", ActionKind::Workload),
            Op::FailBefore => ("fail-before", ActionKind::Fault),
            Op::LoseReply => ("lose-reply", ActionKind::Fault),
            Op::Retry => ("retry", ActionKind::Schedule),
            Op::Rebase => ("rebase", ActionKind::Workload),
            Op::Race => ("hold-post-for-next-writer", ActionKind::Schedule),
        };
        Action::new(format!("{round}:{}:{name}", self.writer), kind)
    }
}

struct Driver {
    seed: u64,
    request_id: u64,
    checks: Vec<Check>,
    witnesses: BTreeSet<&'static str>,
    last: Option<Action>,
}

fn read_request(id: u64) -> Result<Request> {
    let mut line = String::new();
    ensure!(
        io::stdin().read_line(&mut line)? > 0,
        "expected JSONL request"
    );
    let req: Request = serde_json::from_value(parse_json(line.as_bytes())?)?;
    ensure!(
        req.protocol == VERSION && req.request_id == id,
        "invalid request envelope"
    );
    Ok(req)
}

impl Driver {
    fn new() -> Result<Self> {
        let req = read_request(0)?;
        ensure!(
            req.op == "reset" && req.seed.is_some() && req.action.is_none(),
            "expected reset"
        );
        Ok(Self {
            seed: req.seed.context("missing seed")?,
            request_id: 0,
            checks: vec![],
            witnesses: BTreeSet::new(),
            last: None,
        })
    }

    fn check(&mut self, id: &str, expected: impl Serialize, actual: impl Serialize) {
        let (expected, actual) = (json!(expected), json!(actual));
        let check = Check::new(id, expected == actual);
        self.checks.push(if check.ok {
            check
        } else {
            check
                .signature("unexpected_observation")
                .details(json!({"expected": expected, "actual": actual}))
        });
    }

    fn view(&mut self, id: &str, expected: View, actual: Result<View>) {
        match actual {
            Ok(view) => self.check(id, expected, view),
            Err(error) => self.check(id, expected, format!("{error:#}")),
        }
    }

    fn choose(&mut self, round: u8, model: &Catalog, choices: &[Choice]) -> Result<Option<Choice>> {
        let enabled: Vec<_> = choices.iter().map(|choice| choice.action(round)).collect();
        let mut response = Response::new(
            self.request_id,
            digest(&(round, model, &enabled, &self.last))?,
        );
        response.checks = std::mem::take(&mut self.checks);
        response.terminal = enabled.is_empty() || response.checks.iter().any(|c| !c.ok);
        if !response.terminal {
            response.enabled = enabled;
        }
        response.observation =
            Some(json!({"round":round, "generation":model.generation, "last":self.last}));
        response.witnesses = self.witnesses.iter().map(ToString::to_string).collect();
        let mut stdout = io::stdout().lock();
        serde_json::to_writer(&mut stdout, &response)?;
        writeln!(stdout)?;
        stdout.flush()?;
        if response.terminal {
            return Ok(None);
        }
        self.request_id += 1;
        let req = read_request(self.request_id)?;
        ensure!(req.op == "step" && req.seed.is_none(), "expected step");
        self.last = req.action;
        let choice = choices
            .iter()
            .find(|c| Some(c.action(round)) == self.last)
            .context("disabled action")?;
        Ok(Some(*choice))
    }
}

#[derive(Default)]
struct Gate {
    next_post: Mutex<Option<Op>>,
    parked: Notify,
    release: Notify,
}

struct Site {
    endpoint: Uri,
    service: Arc<AppendService>,
    gate: Arc<Gate>,
}

impl Site {
    async fn new(omit_offset: bool) -> Result<Self> {
        let service = Arc::new(AppendService::new(
            Arc::new(InMemory::new()),
            Config::default(),
        )?);
        let gate = Arc::new(Gate::default());
        let http_gate = gate.clone();
        let app = router(service.clone(), Some(TOKEN.into()), 16).layer(middleware::from_fn(
            move |mut request: HttpRequest, next: Next| {
                let gate = http_gate.clone();
                let post = request.method() == Method::POST;
                let fault = if post {
                    gate.next_post.lock().unwrap().take()
                } else {
                    None
                };
                if post && omit_offset {
                    request.headers_mut().remove("append-offset");
                }
                async move {
                    if fault == Some(Op::FailBefore) {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    if fault == Some(Op::Race) {
                        gate.parked.notify_one();
                        gate.release.notified().await;
                    }
                    let response = next.run(request).await;
                    if fault == Some(Op::LoseReply) && response.status().is_success() {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    response
                }
            },
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?).parse()?;
        tokio::spawn(async move { axum::serve(listener, app).await.expect("loopback server") });
        Ok(Self {
            endpoint,
            service,
            gate,
        })
    }

    fn observers(&self) -> Result<[Handle; 2]> {
        Ok([
            Handle::new(&self.endpoint, false)?,
            Handle::new(&self.endpoint, true)?,
        ])
    }

    async fn observe(
        &self,
        driver: &mut Driver,
        model: &Catalog,
        observers: &mut [Handle; 2],
    ) -> Result<()> {
        let generation = self.service.snapshot(LOG).await?.manifest.generation;
        driver.check("client.publications", model.generation, generation);
        Self::read_views(
            driver,
            model,
            observers,
            ["client.tree.visible", "client.sql.visible"],
        )
        .await;
        Ok(())
    }

    async fn read_views(
        driver: &mut Driver,
        model: &Catalog,
        observers: &mut [Handle; 2],
        ids: [&str; 2],
    ) {
        for (index, (handle, id)) in observers.iter_mut().zip(ids).enumerate() {
            let actual = handle
                .begin()
                .await
                .map_err(anyhow::Error::from)
                .and_then(|tx| tx.view());
            driver.view(id, model.view(index == 1), actual);
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Recovery {
    Done,
    Rebase,
    RetryBefore,
    RetryAfter,
}

fn outcome<T>(result: Result<T, Error>) -> String {
    match result {
        Ok(_) => "ok".into(),
        Err(Error::Conflict) => "conflict".into(),
        Err(Error::CommitUnknown(_)) => "unknown".into(),
        Err(error) => error.to_string(),
    }
}

async fn run() -> Result<()> {
    let mut driver = Driver::new()?;
    let site = Site::new(Args::parse().omit_append_offset).await?;
    clients::bootstrap(&site.endpoint).await?;
    let mut writers: Vec<_> = (0..WRITERS)
        .map(|id| Handle::new(&site.endpoint, id >= 2))
        .collect::<Result<_>>()?;
    let mut observers = site.observers()?;
    let mut model = Catalog::initial();
    site.observe(&mut driver, &model, &mut observers).await?;

    // Seed zero isolates the overlapping POSTs for a terminal regression trace.
    let rounds = if driver.seed == 0 { 0 } else { ROUNDS };
    for round in 0..rounds {
        let base = model.clone();
        let mut recovery = [Recovery::Done; WRITERS];
        let mut first_publisher = None;
        // All four writers have private edits before verify-local selects a publisher.
        let mut prepared = Vec::new();
        for (id, writer) in writers.iter_mut().enumerate() {
            let mut tx = writer.begin().await?;
            tx.stage(Job::new(round, id))?;
            prepared.push(Some(tx));
        }
        while prepared.iter().any(Option::is_some) {
            let fresh = base.generation == model.generation;
            let mut choices = Vec::new();
            for (writer, tx) in prepared.iter().enumerate() {
                if tx.is_none() {
                    continue;
                }
                choices.push(Choice {
                    op: Op::Commit,
                    writer,
                });
                if writer == usize::from(round) * 2 {
                    choices.push(Choice {
                        op: Op::Abort,
                        writer,
                    });
                }
                if fresh {
                    choices.extend([Op::LoseReply, Op::FailBefore].map(|op| Choice { op, writer }));
                }
            }
            let Some(Choice { op, writer }) = driver.choose(round, &model, &choices)? else {
                return Ok(());
            };
            let tx = prepared[writer].take().unwrap();
            let job = Job::new(round, writer);
            let mut local = base.clone();
            local.publish(job);
            driver.view(
                if job.sql {
                    "client.sql.snapshot"
                } else {
                    "client.tree.snapshot"
                },
                local.view(job.sql),
                tx.view(),
            );
            if !fresh {
                driver.witnesses.insert(if job.sql {
                    "sql_snapshot_after_peer_commit"
                } else {
                    "tree_snapshot_after_peer_commit"
                });
            }
            if op == Op::Abort {
                drop(tx);
                driver
                    .witnesses
                    .insert(if job.sql { "sql_drop" } else { "tree_drop" });
            } else {
                if matches!(op, Op::FailBefore | Op::LoseReply) {
                    *site.gate.next_post.lock().unwrap() = Some(op);
                }
                let reply = outcome(tx.commit().await);
                let (expected, next) = match op {
                    Op::FailBefore => ("unknown", Recovery::RetryBefore),
                    Op::LoseReply => ("unknown", Recovery::RetryAfter),
                    _ if fresh => ("ok", Recovery::Done),
                    _ => ("conflict", Recovery::Rebase),
                };
                driver.check("client.commit", expected, &reply);
                if fresh && op != Op::FailBefore {
                    model.publish(job);
                    first_publisher = Some(job.sql);
                }
                if !fresh && reply == "conflict" {
                    driver.witnesses.insert(match (first_publisher, job.sql) {
                        (Some(false), false) => "tree_tree_conflict",
                        (Some(true), true) => "sql_sql_conflict",
                        _ => "cross_api_conflict",
                    });
                }
                recovery[writer] = next;
            }
            site.observe(&mut driver, &model, &mut observers).await?;
        }
        drop(prepared);

        while recovery.iter().any(|r| *r != Recovery::Done) {
            let choices: Vec<_> = recovery
                .iter()
                .enumerate()
                .filter_map(|(writer, r)| {
                    let op = match r {
                        Recovery::Done => return None,
                        Recovery::Rebase => Op::Rebase,
                        _ => Op::Retry,
                    };
                    Some(Choice { op, writer })
                })
                .collect();
            let Some(Choice { writer, .. }) = driver.choose(round, &model, &choices)? else {
                return Ok(());
            };
            let job = Job::new(round, writer);
            let handle = &mut writers[writer];
            let pending = recovery[writer];
            recovery[writer] = Recovery::Done;
            if pending == Recovery::Rebase {
                let mut tx = handle.begin().await?;
                tx.stage(job)?;
                driver.check("client.commit", "ok", outcome(tx.commit().await));
                model.publish(job);
            } else {
                driver.check(
                    "client.pending",
                    true,
                    matches!(handle.begin().await, Err(Error::PendingCommit)),
                );
                let published = pending == Recovery::RetryAfter;
                let fresh = model.generation == base.generation;
                let retry = handle.retry().await;
                let actual = match retry {
                    Ok(true) => "ok".into(),
                    Ok(false) => "no pending commit".into(),
                    Err(e) => outcome::<()>(Err(e)),
                };
                driver.check(
                    "client.retry",
                    if published || fresh { "ok" } else { "conflict" },
                    &actual,
                );
                driver.check(
                    "client.retry_cleared",
                    true,
                    matches!(handle.retry().await, Ok(false)),
                );
                if published {
                    driver.witnesses.insert(if job.sql {
                        "sql_lost_reply_resolved"
                    } else {
                        "tree_lost_reply_resolved"
                    });
                    if model.generation > base.generation + 1 {
                        driver
                            .witnesses
                            .insert("peer_published_before_receipt_retry");
                    }
                } else if fresh {
                    model.publish(job);
                    driver.witnesses.insert("precommit_failure_retry_published");
                } else {
                    recovery[writer] = Recovery::Rebase;
                    driver
                        .witnesses
                        .insert("precommit_failure_retry_conflicted");
                }
            }
            site.observe(&mut driver, &model, &mut observers).await?;
        }
    }
    let races: Vec<_> = (0..WRITERS)
        .map(|writer| Choice {
            op: Op::Race,
            writer,
        })
        .collect();
    let Some(race) = driver.choose(rounds, &model, &races)? else {
        return Ok(());
    };
    let winner = race_posts(&site, &mut driver, &mut writers, race.writer).await?;
    model.publish(winner);
    site.observe(&mut driver, &model, &mut observers).await?;
    Site::read_views(
        &mut driver,
        &model,
        &mut site.observers()?,
        ["client.tree.reopened", "client.sql.reopened"],
    )
    .await;
    driver.witnesses.insert("cold_readers_replayed_log");
    driver.choose(rounds, &model, &[])?;
    Ok(())
}

// Park one real POST while the next writer commits on another TCP connection.
async fn race_posts(
    site: &Site,
    driver: &mut Driver,
    writers: &mut [Handle],
    parked: usize,
) -> Result<Job> {
    let winner = (parked + 1) % WRITERS;
    let [held, peer] = writers.get_disjoint_mut([parked, winner])?;
    let held_job = Job::new(ROUNDS, parked);
    let peer_job = Job::new(ROUNDS, winner);
    let mut first = held.begin().await?;
    let mut second = peer.begin().await?;
    first.stage(held_job)?;
    second.stage(peer_job)?;
    *site.gate.next_post.lock().unwrap() = Some(Op::Race);
    let mut first = std::pin::pin!(first.commit());
    tokio::select! {
        done = &mut first => anyhow::bail!("held POST completed before reaching the gate: {done:?}"),
        () = site.gate.parked.notified() => {}
    }
    driver.check("client.race_winner", "ok", outcome(second.commit().await));
    site.gate.release.notify_one();
    driver.check("client.race_loser", "conflict", outcome(first.await));
    driver.witnesses.insert(match (held_job.sql, peer_job.sql) {
        (true, true) => "sql_sql_overlapping_posts",
        (false, false) => "tree_tree_overlapping_posts",
        _ => "tree_sql_overlapping_posts",
    });
    Ok(peer_job)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    run().await
}
