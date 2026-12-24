//! Independent inspection of the bucket and a sequential model of the API.
//! Nothing here calls the WAL's planner, index or storage decoder.
use crate::{
    store::is_root,
    workload::{Line, Range, Request},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use verify_async::history::{linearize, Operation, Verdict};

const SEARCH_STATES: usize = 200_000;

#[derive(Clone, Debug, Default, Serialize)]
pub struct Reply {
    pub status: u16,
    pub length: Option<String>,
    pub content_range: Option<String>,
    pub start: Option<String>,
    pub etag: Option<String>,
    pub bytes: Vec<u8>,
    pub complete: bool,
    /// The body ended in an error after the headers were sent.
    pub interrupted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub request_id: String,
    pub offset: u64,
    pub length: u64,
    pub total_length: u64,
    pub generation: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub receipt: Receipt,
    pub replayed: bool,
}

#[derive(Debug, Serialize)]
pub struct Recorded {
    pub id: usize,
    pub request: Request,
    pub invoked: u64,
    pub headers_at: Option<u64>,
    pub finished: u64,
    /// The process died before the response completed.
    pub crashed: bool,
    pub reply: Option<Reply>,
    /// A fault, conflict or collection race happened during the operation.
    pub disturbed: bool,
    /// A root publication took effect without its reply reaching the proxy.
    pub ambiguous: bool,
}

impl Recorded {
    pub fn unresolved(&self) -> bool {
        self.crashed || self.reply.as_ref().is_some_and(|r| r.status == 503)
    }
}

pub fn acks(request: &Request, reply: &Reply) -> Option<Vec<Ack>> {
    if !reply.complete {
        return None;
    }
    match request {
        Request::Append { .. } => {
            let ack: Ack = serde_json::from_slice(&reply.bytes).ok()?;
            (reply.status == if ack.replayed { 200 } else { 201 }).then(|| vec![ack])
        }
        Request::Batch { .. } if reply.status == 200 => serde_json::from_slice(&reply.bytes).ok(),
        _ => None,
    }
}

pub fn error(reply: &Reply) -> Option<(String, String)> {
    #[derive(Deserialize)]
    struct Body {
        error: String,
        message: String,
    }
    let body: Body = serde_json::from_slice(&reply.bytes).ok()?;
    reply.complete.then_some((body.error, body.message))
}

// ---- Stored bytes ----

#[derive(Deserialize)]
struct StoredRoot {
    rev: u64,
    blocks: Vec<StoredBlock>,
}
#[derive(Deserialize)]
struct StoredBlock {
    rev: u64,
    digest: String,
    header_hash: String,
    header_len: u64,
    size: u64,
    sealed: bool,
    inline: Vec<u8>,
}
#[derive(Deserialize)]
struct StoredRow {
    key: String,
    id: String,
    generation: u64,
    offset: u64,
    expected: Option<u64>,
    length: u64,
    hash: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    line: Line,
    offset: u64,
}

/// Every record that was ever published, by key, in generation order.
#[derive(Default)]
pub struct Ledger {
    rev: u64,
    logs: BTreeMap<String, Vec<Entry>>,
}

#[derive(Debug, Default)]
pub struct Published {
    pub keys: usize,
    pub sealed: bool,
    pub inline: bool,
    pub external: bool,
    pub trimmed: bool,
}

#[derive(Debug)]
pub enum Violation {
    /// A referenced block is gone.
    Collected(String),
    Durability(String),
}

fn hex_digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Ledger {
    /// Decode everything reachable from the root. The visible records must
    /// extend the ledger, and only `may_publish` intents can be added.
    pub fn inspect(
        &mut self,
        objects: &BTreeMap<String, Bytes>,
        retain: usize,
        may_publish: &[&Request],
    ) -> Result<Published, Violation> {
        let bad = |what: String| Violation::Durability(what);
        let Some((path, bytes)) = objects.iter().find(|(path, _)| is_root(path)) else {
            return if self.rev == 0 {
                Ok(Published::default())
            } else {
                Err(bad("the root disappeared".into()))
            };
        };
        if bytes.len() < 32 || Sha256::digest(&bytes[32..])[..] != bytes[..32] {
            return Err(bad("root checksum mismatch".into()));
        }
        let root: StoredRoot =
            bincode::deserialize(&bytes[32..]).map_err(|e| bad(format!("root: {e}")))?;
        if root.rev < self.rev {
            return Err(bad("the root revision moved backward".into()));
        }
        let mut out = Published::default();
        let mut logs: BTreeMap<String, Vec<(u64, Entry)>> = BTreeMap::new();
        for block in &root.blocks {
            let data = if block.inline.is_empty() {
                out.external = true;
                let name = path.strip_suffix("/head").unwrap();
                let name = format!("{name}/blocks/{:020}-{}", block.rev, block.digest);
                objects
                    .get(&name)
                    .ok_or(Violation::Collected(name))?
                    .to_vec()
            } else {
                out.inline = true;
                block.inline.clone()
            };
            out.sealed |= block.sealed;
            let split = block.header_len as usize;
            if data.len() as u64 != block.size
                || split > data.len()
                || hex_digest(&data) != block.digest
                || hex_digest(&data[..split]) != block.header_hash
            {
                return Err(bad(format!("block {} is damaged", block.digest)));
            }
            let rows: Vec<StoredRow> =
                bincode::deserialize(&data[..split]).map_err(|e| bad(format!("block: {e}")))?;
            let mut at = split;
            for row in rows {
                let body = data.get(at..at + row.length as usize);
                let Some(body) = body.filter(|b| Sha256::digest(b)[..] == row.hash) else {
                    return Err(bad(format!("record {} is damaged", row.id)));
                };
                at += body.len();
                logs.entry(row.key).or_default().push((
                    row.generation,
                    Entry {
                        line: Line {
                            id: row.id,
                            body: String::from_utf8_lossy(body).into_owned(),
                            offset: row.expected,
                        },
                        offset: row.offset,
                    },
                ));
            }
            if at != data.len() {
                return Err(bad("trailing block bytes".into()));
            }
        }

        for key in self.logs.keys() {
            if !logs.contains_key(key) {
                return Err(bad(format!("all records of {key} were lost")));
            }
        }
        for (key, rows) in logs {
            let known = self.logs.entry(key.clone()).or_default();
            let before = known.len();
            let first = rows[0].0 as usize;
            let last = rows.last().unwrap().0 as usize;
            if rows.windows(2).any(|w| w[0].0 + 1 != w[1].0) || first == 0 || first > before + 1 {
                return Err(bad(format!("{key} has a gap in its generations")));
            }
            if last < before {
                return Err(bad(format!("{key} lost committed records")));
            }
            for (generation, entry) in rows {
                match known.get(generation as usize - 1) {
                    Some(old) if *old != entry => {
                        return Err(bad(format!("{key} rewrote generation {generation}")));
                    }
                    Some(_) => {}
                    None => {
                        let end = known
                            .last()
                            .map_or(0, |e| e.offset + e.line.body.len() as u64);
                        let owned = may_publish
                            .iter()
                            .any(|r| r.key() == key && r.lines().contains(&entry.line));
                        if entry.offset != end
                            || entry.line.offset.is_some_and(|o| o != end)
                            || !owned
                        {
                            return Err(bad(format!(
                                "{key} gained an unexpected record {}",
                                entry.line.id
                            )));
                        }
                        known.push(entry);
                    }
                }
            }
            let floor = if retain == 0 {
                1
            } else {
                known.len().saturating_sub(retain) + 1
            };
            if first > floor {
                return Err(bad(format!("{key} trimmed a retained record")));
            }
            out.trimmed |= first > 1;
            out.keys += usize::from(known.len() > before);
            // A batch is visible as a whole or not at all.
            for request in may_publish.iter().filter(|r| r.key() == key) {
                let found = |line: &Line| known.iter().any(|e| e.line == *line);
                if known[before..]
                    .iter()
                    .any(|e| request.lines().contains(&e.line))
                    && !request.lines().iter().all(found)
                {
                    return Err(bad(format!("{key} exposed part of a batch")));
                }
            }
        }
        self.rev = root.rev;
        Ok(out)
    }

    /// A receipt may only escape after the root that contains it.
    pub fn acknowledged(&self, request: &Request, ack: &Ack) -> bool {
        let r = &ack.receipt;
        self.logs
            .get(request.key())
            .and_then(|log| log.get((r.generation as usize).checked_sub(1)?))
            .is_some_and(|e| {
                request.lines().contains(&e.line)
                    && e.line.id == r.request_id
                    && e.offset == r.offset
                    && e.line.body.len() as u64 == r.length
                    && r.offset + r.length == r.total_length
            })
    }
}

// ---- Client histories ----

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct Model {
    logs: BTreeMap<String, Vec<Line>>,
    tags: BTreeMap<(String, usize), String>,
}

pub fn check(history: &[&Recorded], retain: usize) -> Result<Verdict, &'static str> {
    let operations: Vec<_> = history
        .iter()
        .map(|op| Operation {
            invoked: op.invoked,
            finished: match op.request {
                // The view is pinned once response headers are visible.
                Request::Get { .. } | Request::Head { .. } => op.headers_at.unwrap_or(op.finished),
                // A publication may still land after the client gives up.
                _ if op.unresolved() => u64::MAX,
                _ => op.finished,
            },
            input: *op,
            output: (),
        })
        .collect();
    linearize(
        &operations,
        Model::default(),
        SEARCH_STATES,
        |state, op, _| {
            if op.request.lines().is_empty() {
                read(state, op, retain).into_iter().collect()
            } else {
                append(state, op, retain)
            }
        },
    )
}

type Planned = Result<(Vec<Line>, Vec<(Receipt, bool)>), String>;

/// Trimming expires a receipt, but a retry that shares a group commit with the
/// trimming append can still find it. `expired` selects between the two.
fn plan(log: &[Line], lines: &[Line], retain: usize, expired: bool) -> Planned {
    let floor = if retain == 0 || expired {
        0
    } else {
        log.len().saturating_sub(retain)
    };
    let mut log = log.to_vec();
    let mut receipts = vec![];
    for line in lines {
        let start = |n: usize| log[..n].iter().map(|l| l.body.len() as u64).sum::<u64>();
        let receipt = |n: usize| {
            let (offset, length) = (start(n), line.body.len() as u64);
            Receipt {
                request_id: line.id.clone(),
                offset,
                length,
                total_length: offset + length,
                generation: n as u64 + 1,
            }
        };
        if let Some(n) = (floor..log.len()).rev().find(|&n| log[n].id == line.id) {
            if log[n] != *line {
                return Err("Idempotency-Key is already bound to a different append intent".into());
            }
            receipts.push((receipt(n), true));
            continue;
        }
        let end = start(log.len());
        if let Some(expected) = line.offset.filter(|&o| o != end) {
            return Err(format!(
                "Append-Offset {expected} does not match current length {end}"
            ));
        }
        receipts.push((receipt(log.len()), false));
        log.push(line.clone());
    }
    Ok((log, receipts))
}

fn append(state: &Model, op: &Recorded, retain: usize) -> Vec<Model> {
    let empty = vec![];
    let key = op.request.key();
    let log = state.logs.get(key).unwrap_or(&empty);
    let mut next = vec![];
    if op.unresolved() {
        let named = op.reply.as_ref().is_none_or(|r| {
            op.crashed || error(r).is_some_and(|(code, _)| code == "retry_same_request")
        });
        if !op.disturbed || !named {
            return next;
        }
        next.push(state.clone());
    }
    for expired in [false, true] {
        let planned = plan(log, op.request.lines(), retain, expired);
        let accepted = op.unresolved()
            || match (&planned, op.reply.as_ref()) {
                (Ok((_, want)), Some(reply)) => acks(&op.request, reply).is_some_and(|got| {
                    got.len() == want.len()
                        && got.iter().zip(want).all(|(ack, (receipt, replayed))| {
                            // A retried group commit finds its own first try.
                            ack.receipt == *receipt
                                && (ack.replayed == *replayed || (ack.replayed && op.ambiguous))
                        })
                }),
                (Err(message), Some(reply)) => {
                    reply.status == 409
                        && error(reply) == Some(("conflict".into(), message.clone()))
                }
                _ => false,
            };
        if let (true, Ok((log, _))) = (accepted, &planned) {
            let mut state = state.clone();
            state.logs.insert(key.into(), log.clone());
            if !next.contains(&state) {
                next.push(state);
            }
        } else if accepted && !next.contains(state) {
            next.push(state.clone());
        }
        if retain == 0 {
            break;
        }
    }
    next
}

fn read(state: &Model, op: &Recorded, retain: usize) -> Option<Model> {
    let Some(reply) = &op.reply else {
        return Some(state.clone()); // crashed before headers
    };
    let partial_body = !reply.complete;
    if partial_body && !op.disturbed {
        return None;
    }
    let failed = |status, code: &str| {
        reply.status == status
            && (matches!(op.request, Request::Head { .. })
                || error(reply).is_some_and(|(found, _)| found == code))
    };
    if op.disturbed && failed(502, "backend_error") {
        return Some(state.clone());
    }
    let (key, range) = match &op.request {
        Request::Get { key, range } => (key, Some(range)),
        Request::Head { key } => (key, None),
        _ => unreachable!(),
    };
    let Some(log) = state.logs.get(key) else {
        return failed(404, "not_found").then(|| state.clone());
    };
    let bytes: Vec<u8> = log.iter().flat_map(|l| l.body.bytes()).collect();
    let trimmed = if retain == 0 {
        0
    } else {
        log.len().saturating_sub(retain)
    };
    let floor: usize = log[..trimmed].iter().map(|l| l.body.len()).sum();
    let length = bytes.len();
    let selected = match range {
        None => Some(0..length),
        Some(Range::Full) => Some(floor..length),
        Some(Range::Closed { start, end }) if *start < length && start <= end => {
            Some(*start..(end + 1).min(length))
        }
        Some(Range::From { start }) if *start < length => Some(*start..length),
        Some(Range::Suffix { count }) if *count > 0 => Some(length.saturating_sub(*count)..length),
        Some(_) => None,
    }
    .filter(|r| range.is_none() || r.start >= floor);
    let Some(selected) = selected else {
        return (failed(416, "invalid_range")
            && reply.content_range.as_deref() == Some(&format!("bytes */{length}")))
        .then(|| state.clone());
    };
    let partial = range.is_some_and(|r| *r != Range::Full || floor > 0);
    let want = if range.is_some() {
        &bytes[selected.clone()]
    } else {
        &[]
    };
    let content = if partial_body {
        want.starts_with(&reply.bytes)
    } else {
        want == reply.bytes
    };
    let tag = reply.etag.as_ref()?;
    if !content
        || reply.status != if partial { 206 } else { 200 }
        || reply.length.as_deref() != Some(&selected.len().to_string())
        || reply.start.as_deref() != Some(&floor.to_string())
        || reply.content_range
            != partial.then(|| format!("bytes {}-{}/{length}", selected.start, selected.end - 1))
        || state
            .tags
            .iter()
            .any(|((k, n), seen)| k == key && (*n == log.len()) != (seen == tag))
    {
        return None;
    }
    let mut next = state.clone();
    next.tags.insert((key.clone(), log.len()), tag.clone());
    Some(next)
}
