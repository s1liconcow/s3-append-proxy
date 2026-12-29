//! Deterministic network scheduler driving the production Raft replica and SQLite store.
mod oracle;

use super::{
    replica::{Position, Replica},
    store::{Store, FRESH_ENTRIES, LOG_TAIL},
    Command, DrainRecord, Limits,
};
use crate::{manifest_etag, read_entries, AppendService, Config, ProxyError};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use clap::{Parser, ValueEnum};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use oracle::{History, Intent};
use raft::prelude::{Message, MessageType};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{self, BufRead, Write},
    path::Path,
    sync::Arc,
};
use verify_protocol::{Action, ActionKind, Check, Request, Response};

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Mutant {
    UnconfirmedEviction,
    StaleRead,
}

#[derive(Parser)]
struct Args {
    #[arg(long)]
    mutant: Option<Mutant>,
}

struct ClientWrite {
    node: usize,
    intent: Intent,
    lost_reply: bool,
}

struct PendingRead {
    node: usize,
    acknowledged: u64,
    isolated: bool,
}

struct PinnedRead {
    node: usize,
    manifest: append_core::Manifest,
    expected: Vec<u8>,
    archive_count: usize,
}

struct Group {
    number: usize,
    key: String,
    nodes: Vec<Option<Replica>>,
    queue: VecDeque<Message>,
    isolated: Option<usize>,
    proposals: BTreeMap<Position, ClientWrite>,
    reads: BTreeMap<u64, PendingRead>,
    history: History,
    pinned: Option<PinnedRead>,
    cloud: usize,
    waiting: Option<DrainRecord>,
    generated: u64,
    lost_drain_reply: bool,
}

impl Group {
    fn new(number: usize, key: String, directory: &Path, limits: &Limits) -> Result<Self> {
        let mut group = Self {
            number,
            key,
            nodes: Vec::new(),
            queue: VecDeque::new(),
            isolated: None,
            proposals: BTreeMap::new(),
            reads: BTreeMap::new(),
            history: History::default(),
            pinned: None,
            cloud: 0,
            waiting: None,
            generated: 0,
            lost_drain_reply: false,
        };
        for id in 0..if number == 2 { 1 } else { 3 } {
            group.nodes.push(Some(group.reopen(directory, limits, id)?));
        }
        Ok(group)
    }

    fn reopen(&self, directory: &Path, limits: &Limits, node: usize) -> Result<Replica> {
        let path = directory.join(format!("{}.{}.sqlite", self.number, node));
        let ssd = self.number < 2;
        let voters = if ssd { vec![1, 2, 3] } else { vec![1] };
        let store = Store::open(
            ssd.then_some(path.as_path()),
            voters,
            limits.clone(),
            "verification-v1",
        )?;
        // Deterministic election delays make native Raft message ordering replayable.
        Replica::open(node as u64 + 1, store, limits, Some(14 + node))
    }

    fn leader(&self) -> Option<usize> {
        self.nodes.iter().enumerate().find_map(|(id, node)| {
            (self.isolated != Some(id) && node.as_ref().is_some_and(Replica::is_leader))
                .then_some(id)
        })
    }

    fn partitioned(&self, from: usize, to: usize) -> bool {
        self.nodes[to].is_none()
            || self.nodes[from].is_none()
            || self
                .isolated
                .is_some_and(|isolated| from == isolated || to == isolated)
    }

    fn poll(&mut self, node: usize, verdicts: &mut Verdicts) -> Result<()> {
        let Some(replica) = self.nodes[node].as_mut() else {
            return Ok(());
        };
        let out = replica.poll()?;
        self.queue.extend(out.messages);
        for (position, result) in out.writes {
            if let Some(client) = self.proposals.get(&position) {
                let acknowledged = client.node == node && !client.lost_reply;
                let valid = self
                    .history
                    .observe(position, &client.intent, &result, acknowledged);
                verdicts.check("tier.intent", valid, "client-result-differs-from-history");
                if acknowledged {
                    match &result {
                        Ok(Some(reply)) if reply.replayed => verdicts.witness("exact_retry"),
                        Ok(Some(_)) if self.number == 2 && self.cloud == 0 => {
                            verdicts.witness("memory_ack_before_s3")
                        }
                        Err(ProxyError::Conflict(_)) if client.intent.offset == Some(u64::MAX) => {
                            verdicts.witness("offset_conflict")
                        }
                        Err(ProxyError::Conflict(_)) => verdicts.witness("idempotency_conflict"),
                        _ => {}
                    }
                }
                if acknowledged && self.isolated == Some(node) && result.is_ok() {
                    verdicts.check(
                        "tier.committed_history",
                        false,
                        "isolated-leader-acknowledged",
                    );
                }
            }
        }
        if !out.reads.is_empty() {
            let manifest = replica.store.manifest(&self.key)?;
            for ticket in out.reads {
                if let Some(read) = self.reads.remove(&ticket) {
                    self.record_read(read, manifest.clone(), verdicts);
                }
            }
        }
        Ok(())
    }

    fn record_read(
        &mut self,
        read: PendingRead,
        manifest: Option<append_core::Manifest>,
        verdicts: &mut Verdicts,
    ) {
        let count = manifest.as_ref().map_or(0, |value| value.generation);
        verdicts.check(
            "tier.read_index",
            !(read.isolated && self.isolated == Some(read.node)) && count >= read.acknowledged,
            "read-without-valid-quorum",
        );
        if let Some(manifest) = manifest {
            self.pinned = Some(PinnedRead {
                node: read.node,
                expected: self.history.bytes(count as usize),
                manifest,
                archive_count: self.cloud,
            });
        }
    }

    fn deliver(&mut self, back: bool, verdicts: &mut Verdicts) -> Result<()> {
        let message = if back {
            self.queue.pop_back()
        } else {
            self.queue.pop_front()
        };
        let Some(message) = message else {
            return Ok(());
        };
        let from = message.from as usize - 1;
        let to = message.to as usize - 1;
        let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
        let reachable = !self.partitioned(from, to);
        if reachable {
            let follower = self.nodes[to].as_mut().unwrap();
            let old = follower.store.applied();
            follower.step(message)?;
            self.poll(to, verdicts)?;
            if snapshot && self.nodes[to].as_ref().unwrap().store.applied() > old {
                verdicts.witness("snapshot_catchup");
            }
        }
        if let Some(source) = &mut self.nodes[from] {
            if !reachable || snapshot {
                source.transport_result(to as u64 + 1, snapshot, reachable);
                self.poll(from, verdicts)?;
            }
        }
        Ok(())
    }

    fn settle(&mut self, verdicts: &mut Verdicts) -> Result<()> {
        for _ in 0..256 {
            if self.queue.is_empty() {
                return Ok(());
            }
            self.deliver(false, verdicts)?;
        }
        anyhow::bail!("deterministic message queue failed to quiesce")
    }

    fn advance(&mut self, count: usize, verdicts: &mut Verdicts) -> Result<()> {
        for _ in 0..count {
            for node in 0..self.nodes.len() {
                if let Some(replica) = &mut self.nodes[node] {
                    if self.isolated != Some(node) {
                        replica.tick();
                        self.poll(node, verdicts)?;
                    }
                }
            }
            self.settle(verdicts)?;
        }
        Ok(())
    }

    fn propose(
        &mut self,
        node: usize,
        intent: Intent,
        lost_reply: bool,
        verdicts: &mut Verdicts,
    ) -> Result<()> {
        let replica = self.nodes[node].as_mut().unwrap();
        let position = replica.propose(&Command::Append {
            key: self.key.clone(),
            request_id: intent.id.clone(),
            payload: Bytes::copy_from_slice(&intent.data),
            expected_offset: intent.offset,
        })?;
        if let Some(position) = position {
            self.proposals.insert(
                position,
                ClientWrite {
                    node,
                    intent,
                    lost_reply,
                },
            );
            self.poll(node, verdicts)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Verdicts {
    checks: BTreeMap<&'static str, (bool, &'static str)>,
    witnesses: BTreeSet<&'static str>,
}

impl Verdicts {
    fn check(&mut self, id: &'static str, ok: bool, signature: &'static str) {
        if self.checks.get(id).is_none_or(|(current, _)| *current) {
            self.checks.insert(id, (ok, signature));
        }
    }

    fn witness(&mut self, witness: &'static str) {
        self.witnesses.insert(witness);
    }

    fn response(&self) -> Vec<Check> {
        self.checks
            .iter()
            .map(|(id, (ok, signature))| {
                if *ok {
                    Check::new(*id, true)
                } else {
                    Check::new(*id, false).signature(*signature)
                }
            })
            .collect()
    }
}

struct World {
    groups: Vec<Group>,
    directory: tempfile::TempDir,
    limits: Limits,
    config: Config,
    archive: Arc<AppendService>,
    ticket: u64,
    mutant: Option<Mutant>,
    verdicts: Verdicts,
}

impl World {
    fn new(mutant: Option<Mutant>) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let config = Config {
            max_append_bytes: 4096,
            ..Config::default()
        };
        // Large enough for the cache to keep manifests from the tables for a while.
        let limits = Limits::new(&config, 256 * 1024);
        let archive = Arc::new(AppendService::new(
            Arc::new(InMemory::new()),
            config.clone(),
        )?);
        let mut verdicts = Verdicts::default();
        let mut groups = Vec::new();
        for number in 0..3 {
            // The memory group is a separate one-voter process with the same production state machine.
            let key = if number < 2 {
                (0..)
                    .map(|n| format!("logs/ssd-{n}"))
                    .find(|key| super::shard_index(key, 2) == number)
                    .unwrap()
            } else {
                "logs/memory".to_owned()
            };
            let mut group = Group::new(number, key, directory.path(), &limits)?;
            let first = if number == 1 { 1 } else { 0 };
            group.nodes[first].as_mut().unwrap().campaign()?;
            group.poll(first, &mut verdicts)?;
            group.settle(&mut verdicts)?;
            groups.push(group);
        }
        Ok(Self {
            groups,
            directory,
            limits,
            config,
            archive,
            ticket: 0,
            mutant,
            verdicts,
        })
    }

    fn actions(&self) -> Vec<Action> {
        let mut actions = Vec::new();
        for group in &self.groups {
            let mut add = |kind, verb| {
                let id = format!("{verb}:{}", group.number);
                actions.push(Action::new(id, kind));
            };
            if group.leader().is_some() {
                for verb in ["append", "retry", "conflict", "offset", "lose_client"] {
                    add(ActionKind::Workload, verb);
                }
                add(ActionKind::Workload, "read");
                if group.waiting.is_none() {
                    add(ActionKind::Schedule, "pin_drain");
                }
                if group.number < 2 && group.isolated.is_none() {
                    add(ActionKind::Fault, "isolate");
                }
                if group.number < 2
                    && group.nodes.iter().any(Option::is_none)
                    && group.generated < 50
                {
                    add(ActionKind::Schedule, "compact");
                }
            }
            if group.number == 2 && group.cloud != 0 {
                add(ActionKind::Fault, "reopen_memory");
            }
            if group.waiting.is_some() {
                for verb in ["publish", "lose_archive", "corrupt_payload"] {
                    add(ActionKind::Schedule, verb);
                }
            }
            if !group.queue.is_empty() {
                add(ActionKind::Schedule, "deliver");
                add(ActionKind::Schedule, "reorder");
                add(ActionKind::Schedule, "settle");
            }
            if let Some(isolated) = group.isolated {
                add(ActionKind::Schedule, "heal");
                if group.nodes[isolated]
                    .as_ref()
                    .is_some_and(Replica::is_leader)
                {
                    add(ActionKind::Fault, "read_isolated");
                    add(ActionKind::Fault, "append_isolated");
                }
            }
            if let Some(pinned) = &group.pinned {
                if group.nodes[pinned.node].is_some() {
                    add(ActionKind::Workload, "consume");
                }
            }
            if group.number < 2 {
                add(ActionKind::Time, "election");
                if group.nodes.iter().all(Option::is_some) {
                    add(ActionKind::Fault, "stop_follower");
                    if group.leader().is_some() {
                        add(ActionKind::Fault, "stop_leader");
                    }
                } else {
                    add(ActionKind::Schedule, "restart");
                }
            }
        }
        actions
    }

    async fn step(&mut self, id: &str) -> Result<()> {
        let (verb, number) = id.split_once(':').context("action encoding")?;
        let group = &mut self.groups[number.parse::<usize>()?];
        let verdicts = &mut self.verdicts;
        match verb {
            "append" | "lose_client" | "append_isolated" => {
                group.generated += 1;
                let intent = Intent {
                    id: format!("id-{}", group.generated),
                    data: vec![group.generated as u8, b'\n'],
                    offset: None,
                };
                let target = if verb == "append_isolated" {
                    group.isolated.unwrap()
                } else {
                    group.leader().unwrap()
                };
                group.propose(target, intent, verb == "lose_client", verdicts)?;
            }
            "retry" | "conflict" | "offset" => {
                let first = group
                    .history
                    .records
                    .first()
                    .and_then(|record| group.proposals.get(&record.position));
                let mut intent = first.map_or_else(
                    || Intent {
                        id: "id-base".into(),
                        data: b"base".to_vec(),
                        offset: None,
                    },
                    |client| client.intent.clone(),
                );
                if verb == "conflict" {
                    intent.data.push(b'!');
                }
                if verb == "offset" {
                    intent.id = "bad-offset".into();
                    intent.offset = Some(u64::MAX);
                }
                group.propose(group.leader().unwrap(), intent, false, verdicts)?;
            }
            "deliver" => group.deliver(false, verdicts)?,
            "reorder" => group.deliver(true, verdicts)?,
            "settle" => group.settle(verdicts)?,
            "isolate" => {
                group.isolated = group.leader();
                verdicts.witness("leader_partition");
            }
            "heal" => {
                group.isolated = None;
                group.advance(4, verdicts)?;
            }
            "election" => {
                let previous = group.leader();
                group.advance(20, verdicts)?;
                if previous.is_none() && group.leader().is_some() {
                    verdicts.witness("majority_failover");
                }
            }
            "stop_follower" | "stop_leader" => {
                let node = if verb == "stop_leader" {
                    group.leader().unwrap()
                } else {
                    (0..group.nodes.len())
                        .find(|id| Some(*id) != group.leader())
                        .unwrap()
                };
                group.nodes[node] = None;
                group.reads.retain(|_, read| read.node != node);
            }
            "restart" => {
                let node = group.nodes.iter().position(Option::is_none).unwrap();
                let replica = group.reopen(self.directory.path(), &self.limits, node)?;
                if replica.store.manifest(&group.key)?.is_some() {
                    verdicts.witness("ssd_restart_with_data");
                }
                if replica.store.behind() > 0 {
                    verdicts.witness("ssd_restart_repeats_log");
                }
                group.nodes[node] = Some(replica);
                group.poll(node, verdicts)?;
                group.advance(6, verdicts)?;
            }
            "compact" => {
                let node = group.leader().unwrap();
                // Enough to drop log entries that a stopped follower lacks.
                for _ in 0..FRESH_ENTRIES + LOG_TAIL + 2 {
                    group.generated += 1;
                    let intent = Intent {
                        id: format!("id-{}", group.generated),
                        data: b"snapshot\n".to_vec(),
                        offset: None,
                    };
                    group.propose(node, intent, false, verdicts)?;
                    group.settle(verdicts)?;
                }
            }
            "read" | "read_isolated" => {
                let isolated = verb == "read_isolated";
                let node = if isolated {
                    group.isolated.unwrap()
                } else {
                    group.leader().unwrap()
                };
                let read = PendingRead {
                    node,
                    acknowledged: group.history.acknowledged,
                    isolated,
                };
                if isolated {
                    verdicts.witness("isolated_read_attempt");
                }
                let replica = group.nodes[node].as_mut().unwrap();
                if self.mutant == Some(Mutant::StaleRead) {
                    let manifest = replica.store.manifest(&group.key)?;
                    group.record_read(read, manifest, verdicts);
                } else {
                    self.ticket += 1;
                    if replica.begin_read(self.ticket) {
                        group.reads.insert(self.ticket, read);
                        group.poll(node, verdicts)?;
                    }
                }
            }
            "consume" => {
                let pinned = group.pinned.take().unwrap();
                let replica = group.nodes[pinned.node].as_ref().unwrap();
                let archived = replica
                    .store
                    .local_state(&group.key)?
                    .map_or(0, |(_, count)| count);
                let mut local = BTreeMap::new();
                for index in 0..pinned.manifest.entries.len() {
                    if let Some(payload) = replica.store.pending(&group.key, index as u64 + 1)? {
                        local.insert(index as u64 + 1, payload);
                    }
                }
                let archive = self.archive.clone();
                let etag = manifest_etag(&pinned.manifest)?;
                let read = read_entries(
                    pinned.manifest.length,
                    pinned.manifest.entries,
                    etag,
                    None,
                    &self.config,
                    |_| self.config.prefetch,
                    move |index, entry| {
                        let local = local.get(&index).cloned();
                        let archive = archive.clone();
                        async move {
                            match local {
                                Some(bytes) => Ok(bytes),
                                None => archive.segment_bytes(&entry).await,
                            }
                        }
                    },
                )?;
                let content = read
                    .stream
                    .try_collect::<Vec<_>>()
                    .await
                    .map(|chunks| chunks.concat());
                verdicts.check(
                    "tier.snapshot_bytes",
                    content.is_ok_and(|bytes| bytes == pinned.expected),
                    "pinned-bytes-changed",
                );
                if archived as usize > pinned.archive_count {
                    verdicts.witness("snapshot_overlapping_drain");
                }
            }
            "reopen_memory" => {
                let archived = self.archive.snapshot(&group.key).await?;
                let mut recovered = group.reopen(self.directory.path(), &self.limits, 0)?;
                recovered.campaign()?;
                recovered.poll()?;
                let position = recovered
                    .propose(&Command::ImportArchive {
                        key: group.key.clone(),
                        manifest: archived.manifest,
                    })?
                    .context("restored memory replica should be leader")?;
                let result = recovered.poll()?;
                ensure!(
                    result
                        .writes
                        .iter()
                        .any(|(applied, reply)| *applied == position && reply.is_ok()),
                    "could not import the S3 prefix"
                );
                let local = recovered.store.local_state(&group.key)?;
                let valid = local.is_some_and(|(manifest, count)| {
                    count as usize == group.cloud && group.history.matches(&manifest, group.cloud)
                });
                verdicts.check(
                    "tier.committed_history",
                    valid,
                    "archived-prefix-lost-after-memory-restart",
                );
                verdicts.witness("memory_archive_recovery");
            }
            "pin_drain" => {
                let leader = group.leader().unwrap();
                group.waiting = group.nodes[leader].as_ref().unwrap().store.next_drain("")?;
            }
            "publish" | "lose_archive" | "corrupt_payload" => {
                let mut record = group.waiting.take().unwrap();
                if verb == "corrupt_payload" {
                    let mut corrupt = record.payload.to_vec();
                    corrupt[0] ^= 0xff;
                    record.payload = corrupt.into();
                    verdicts.witness("corrupt_local_payload");
                }
                let command = if self.mutant == Some(Mutant::UnconfirmedEviction) {
                    Ok(record.confirmed())
                } else {
                    record.publish(&self.archive).await
                };
                if let Ok(snapshot) = self.archive.snapshot(&group.key).await {
                    let archived = snapshot.manifest.generation as usize;
                    let valid = group.history.matches(&snapshot.manifest, archived);
                    verdicts.check("tier.archive_prefix", valid, "cloud-archive-diverged");
                    if valid {
                        group.cloud = archived;
                    }
                }
                if verb == "lose_archive" && command.is_ok() {
                    group.lost_drain_reply = true;
                } else if let (Ok(command), Some(node)) = (command, group.leader()) {
                    group.nodes[node].as_mut().unwrap().propose(&command)?;
                    group.poll(node, verdicts)?;
                    if group.lost_drain_reply {
                        group.lost_drain_reply = false;
                        verdicts.witness("archive_reply_loss_retry");
                    }
                }
            }
            _ => anyhow::bail!("unrecognized action {id}"),
        }
        Ok(())
    }

    fn check(&mut self) -> Result<()> {
        for group in &self.groups {
            for replica in group.nodes.iter().flatten() {
                let expected = group.history.applied_count(replica.store.applied());
                let (manifest, archived) =
                    replica.store.local_state(&group.key)?.unwrap_or_default();
                self.verdicts.check(
                    "tier.committed_history",
                    group.history.matches(&manifest, expected),
                    "committed-prefix-lost",
                );
                self.verdicts.check(
                    "tier.archive_prefix",
                    archived as usize <= group.cloud,
                    "evicted-before-confirmed-archive",
                );
                for index in 0..expected {
                    let pending = replica.store.pending(&group.key, index as u64 + 1)?;
                    let correct = if index < archived as usize {
                        pending.is_none()
                    } else {
                        pending.as_deref() == Some(group.history.payload(index))
                    };
                    self.verdicts
                        .check("tier.archive_prefix", correct, "pending-payload-lost");
                }
            }
        }
        Ok(())
    }

    fn observe(&self) -> Result<Value> {
        let mut groups = Vec::new();
        for group in &self.groups {
            let replicas = group
                .nodes
                .iter()
                .map(|node| {
                    node.as_ref()
                        .map(|replica| {
                            Ok::<_, anyhow::Error>((
                                replica.leader(),
                                replica.is_leader(),
                                replica.store.applied(),
                            ))
                        })
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            groups.push(json!({
                "replicas": replicas,
                "queue": group.queue.iter().map(|m| (m.from, m.to, m.get_msg_type() as u32, m.term, m.index)).collect::<Vec<_>>(),
                "history": &group.history,
                "isolated": group.isolated,
                "cloud": group.cloud,
                "pinned": group.pinned.as_ref().map(|pin| (pin.node, pin.expected.len())),
                "drain": group.waiting.as_ref().map(|record| record.receipt.generation),
                "read_tickets": group.reads.len()
            }));
        }
        Ok(json!(groups))
    }
}

pub fn run() -> Result<()> {
    let args = Args::parse();
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
        let mut world = None;
        for (id, line) in io::stdin().lock().lines().enumerate() {
            let raw = verify_protocol::parse_json(line?.as_bytes())?;
            let request: Request = serde_json::from_value(raw)?;
            ensure!(request.protocol == 1 && request.request_id == id as u64, "protocol/request ID mismatch");
            match request.op.as_str() {
                "reset" if id == 0 && request.seed.is_some() && request.action.is_none() => {
                    world = Some(World::new(args.mutant)?);
                }
                "step" if id > 0 && request.seed.is_none() => {
                    let world = world.as_mut().context("reset before stepping")?;
                    let action = request.action.context("missing action")?;
                    ensure!(world.actions().contains(&action), "action is unavailable");
                    world.verdicts.checks.clear();
                    world.step(&action.id).await?;
                }
                _ => anyhow::bail!("invalid request operation"),
            }
            let world = world.as_mut().context("missing world")?;
            world.check()?;
            let observation = world.observe()?;
            let mut response = Response::new(request.request_id, append_core::digest_hex(&serde_json::to_vec(&observation)?));
            response.enabled = world.actions();
            response.checks = world.verdicts.response();
            response.witnesses = world.verdicts.witnesses.iter().map(ToString::to_string).collect();
            response.observation = Some(json!({
                "committed": world.groups.iter().map(|group| group.history.records.len()).collect::<Vec<_>>(),
                "archived": world.groups.iter().map(|group| group.cloud).collect::<Vec<_>>()
            }));
            let mut stdout = io::stdout().lock();
            serde_json::to_writer(&mut stdout, &response)?;
            writeln!(stdout)?;
            stdout.flush()?;
        }
        Ok(())
    })
}
