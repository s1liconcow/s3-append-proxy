use super::{store::Store, Applied, Command, Limits};
use anyhow::Result;
use raft::prelude::{Message, Snapshot};
use raft::{Config, RawNode, SnapshotStatus, StateRole, INVALID_ID};
use std::collections::BTreeMap;

pub(super) type Position = (u64, u64);

#[derive(Default)]
pub(super) struct Output {
    pub messages: Vec<Message>,
    pub writes: Vec<(Position, Applied)>,
    pub reads: Vec<u64>,
}

pub(super) struct Replica {
    pub store: Store,
    raw: RawNode<Store>,
    reads: BTreeMap<u64, u64>,
}

impl Replica {
    pub fn new(id: u64, store: Store, limits: &Limits) -> Result<Self> {
        Self::open(id, store, limits, None)
    }

    pub fn open(
        id: u64,
        store: Store,
        limits: &Limits,
        election_tick: Option<usize>,
    ) -> Result<Self> {
        let wire_limit = (limits.append + 8192) as u64;
        let config = Config {
            id,
            applied: store.applied(),
            election_tick: 12,
            heartbeat_tick: 2,
            min_election_tick: election_tick.unwrap_or(0),
            max_election_tick: election_tick.map_or(0, |minimum| minimum + 1),
            check_quorum: true,
            pre_vote: true,
            max_size_per_msg: wire_limit,
            max_inflight_msgs: 4,
            max_uncommitted_size: wire_limit * 4,
            max_committed_size_per_ready: wire_limit * 2,
            ..Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let raw = RawNode::new(&config, store.clone(), &logger)?;
        Ok(Self {
            store,
            raw,
            reads: BTreeMap::new(),
        })
    }

    pub fn leader(&self) -> u64 {
        self.raw.raft.leader_id
    }

    pub fn is_leader(&self) -> bool {
        self.raw.raft.state == StateRole::Leader
    }

    pub fn campaign(&mut self) -> raft::Result<()> {
        self.raw.campaign()
    }

    pub fn tick(&mut self) {
        self.raw.tick();
    }

    pub fn step(&mut self, message: Message) -> raft::Result<()> {
        self.raw.step(message)
    }

    pub fn transport_result(&mut self, to: u64, snapshot: bool, delivered: bool) {
        if !delivered {
            self.raw.report_unreachable(to);
        }
        if snapshot {
            let status = if delivered {
                SnapshotStatus::Finish
            } else {
                SnapshotStatus::Failure
            };
            self.raw.report_snapshot(to, status);
        }
    }

    pub fn propose(&mut self, command: &Command) -> Result<Option<Position>> {
        if !self.is_leader() {
            return Ok(None);
        }
        let index = self.raw.raft.raft_log.last_index() + 1;
        let term = self.raw.raft.term;
        match self.raw.propose(Vec::new(), bincode::serialize(command)?) {
            Ok(()) => Ok(Some((index, term))),
            Err(raft::Error::ProposalDropped) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn begin_read(&mut self, ticket: u64) -> bool {
        if self.leader() == INVALID_ID || !self.is_leader() {
            return false;
        }
        self.raw.read_index(ticket.to_le_bytes().into());
        true
    }

    pub fn discard_reads(&mut self) {
        self.reads.clear();
    }

    pub fn poll(&mut self) -> Result<Output> {
        let mut out = Output::default();
        if self.raw.has_ready() {
            // Everything in `out` leaves this replica after the transaction.
            // One transaction, and so one sync, then covers the whole round.
            let store = self.store.clone();
            store.atomically(|| self.advance(&mut out))?;
        }
        let applied = self.store.applied();
        self.reads.retain(|ticket, index| {
            if *index > applied {
                return true;
            }
            out.reads.push(*ticket);
            false
        });
        Ok(out)
    }

    fn advance(&mut self, out: &mut Output) -> Result<()> {
        while self.raw.has_ready() {
            let mut ready = self.raw.ready();
            let snapshot = (ready.snapshot() != &Snapshot::default()).then_some(ready.snapshot());
            // Persist term, vote, log and incoming snapshot before releasing any
            // messages or client receipts. Application results may be rebuilt
            // from those persisted committed entries after an interrupted apply.
            self.store.persist(snapshot, ready.entries(), ready.hs())?;
            out.messages.extend(ready.take_messages());
            out.messages.extend(ready.take_persisted_messages());
            for state in ready.take_read_states() {
                let ticket = u64::from_le_bytes(state.request_ctx.as_slice().try_into()?);
                self.reads.insert(ticket, state.index);
            }
            let applied = self.store.apply(ready.take_committed_entries())?;
            out.writes.extend(
                applied
                    .into_iter()
                    .map(|(index, term, reply)| ((index, term), reply)),
            );
            let mut light = self.raw.advance(ready);
            if let Some(commit) = light.commit_index() {
                self.store.persist_commit(commit)?;
            }
            out.messages.extend(light.take_messages());
            let applied = self.store.apply(light.take_committed_entries())?;
            out.writes.extend(
                applied
                    .into_iter()
                    .map(|(index, term, reply)| ((index, term), reply)),
            );
            self.raw.advance_apply();
        }
        Ok(())
    }
}
