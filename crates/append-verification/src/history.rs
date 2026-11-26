//! Sequential HTTP contract and independent inspection of published bytes.
//! This module uses neither AppendService nor append-core's planner, manifest,
//! receipt, or range helpers.
use crate::{
    wire::{Publication, Resource},
    workload::{Intent, Range, Request, CAPACITY},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use verify_async::history::{linearize, Operation, Verdict};

const SEARCH_STATES: usize = 50_000;

#[derive(Clone, Debug, Serialize)]
pub struct Reply {
    pub status: u16,
    pub length: Option<String>,
    pub content_range: Option<String>,
    pub etag: Option<String>,
    pub bytes: Vec<u8>,
    pub complete: bool,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Outcome {
    Response { reply: Reply },
    Cancelled { visible: Option<Reply> },
}

#[derive(Debug, Serialize)]
pub struct Recorded {
    pub id: u64,
    pub request: Request,
    pub invoked: u64,
    pub headers_at: Option<u64>,
    pub finished: u64,
    pub outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    request_id: String,
    offset: u64,
    length: u64,
    total_length: u64,
    generation: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendReply {
    receipt: Receipt,
    replayed: bool,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: String,
    message: String,
}

pub fn error(reply: &Reply) -> Option<(String, String)> {
    if !reply.complete {
        return None;
    }
    let error: ErrorBody = serde_json::from_slice(&reply.bytes).ok()?;
    Some((error.error, error.message))
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Hash)]
struct Model {
    objects: BTreeMap<String, Vec<Intent>>,
    etags: BTreeMap<(String, usize), String>,
}

struct Facts<'a> {
    request: &'a Request,
    published: bool,
    wire_receipt: Option<&'a Receipt>,
    faulted: bool,
    reply_lost: bool,
}

pub struct Checked {
    pub verdict: Verdict,
    pub durability_error: Option<String>,
}

pub fn check(
    history: &[&Recorded],
    publications: &[Publication],
    faults: &BTreeSet<u64>,
    lost_replies: &BTreeSet<u64>,
) -> Result<Checked, &'static str> {
    let projected = check_publications(history, publications);
    let committed: BTreeMap<_, _> = publications
        .iter()
        .filter(|put| put.resource == Resource::Manifest)
        .map(|put| (put.operation, put.step))
        .collect();
    let operations: Vec<_> = history
        .iter()
        .map(|op| {
            let commit = committed.get(&op.id).copied();
            // Only an unresolved write can remain in flight beyond the client
            // boundary. A later confirmed operation cannot be moved that way.
            let finished = if !matches!(op.request, Request::Post(_)) {
                // Once response headers are visible, the selected generation
                // has already been pinned, even if the body is still streaming.
                op.headers_at.unwrap_or(op.finished)
            } else if matches!(op.outcome, Outcome::Cancelled { .. }) || retry(&op.outcome) {
                op.finished.max(commit.unwrap_or(0))
            } else {
                op.finished
            };
            Operation {
                invoked: op.invoked,
                finished,
                input: Facts {
                    request: &op.request,
                    published: commit.is_some(),
                    wire_receipt: projected.as_ref().ok().and_then(|r| r.get(&op.id)),
                    faulted: faults.contains(&op.id),
                    reply_lost: lost_replies.contains(&op.id),
                },
                output: &op.outcome,
            }
        })
        .collect();
    let verdict = linearize(
        &operations,
        Model::default(),
        SEARCH_STATES,
        |state, input, output| {
            let next = match input.request {
                Request::Post(intent) => append(state, intent, input, output),
                Request::Get { key, range } => read(state, key, Some(range), input, output),
                Request::Head { key } => read(state, key, None, input, output),
            };
            next.into_iter().collect()
        },
    )?;
    Ok(Checked {
        verdict,
        durability_error: projected.err(),
    })
}

fn retry(outcome: &Outcome) -> bool {
    matches!(outcome, Outcome::Response { reply } if reply.status == 503)
}

fn append(state: &Model, intent: &Intent, facts: &Facts<'_>, outcome: &Outcome) -> Option<Model> {
    let entries = state
        .objects
        .get(&intent.key)
        .map_or(&[][..], Vec::as_slice);
    let mut length = 0;
    let mut existing = None;
    for (i, entry) in entries.iter().enumerate() {
        if entry.id == intent.id {
            existing = Some((entry, receipt(entry, length, i + 1)));
        }
        length += entry.body.len() as u64;
    }

    let indeterminate = retry(outcome) || matches!(outcome, Outcome::Cancelled { .. });
    if let Outcome::Response { reply } = outcome {
        if !reply.complete {
            return None;
        }
        if reply.status == 503
            && (!facts.faulted
                || !matches!(error(reply), Some((code, _)) if code == "retry_same_request"))
        {
            return None;
        }
    } else if matches!(outcome, Outcome::Cancelled { visible: Some(_) }) {
        // With these small POST responses, headers and receipt are collected in
        // a single poll. Cancellation can only interrupt a still-pending POST.
        return None;
    }
    if indeterminate && !facts.published {
        return Some(state.clone());
    }
    if let Some((original, receipt)) = existing {
        if facts.published || indeterminate {
            return None;
        }
        if intent == original {
            return acknowledged(outcome, 200, receipt).then(|| state.clone());
        }
        return rejected(
            outcome,
            409,
            "conflict",
            Some("Idempotency-Key is already bound to a different append intent"),
        )
        .then(|| state.clone());
    }
    if let Some(expected) = intent.offset.filter(|offset| *offset != length) {
        let message = format!("Append-Offset {expected} does not match current length {length}");
        return (!facts.published && rejected(outcome, 409, "conflict", Some(&message)))
            .then(|| state.clone());
    }
    if entries.len() == CAPACITY {
        return (!facts.published && rejected(outcome, 507, "manifest_full", None))
            .then(|| state.clone());
    }

    let receipt = receipt(intent, length, entries.len() + 1);
    if !facts.published || facts.wire_receipt.is_some_and(|stored| *stored != receipt) {
        return None;
    }
    if !indeterminate
        && !(facts.reply_lost && acknowledged(outcome, 200, receipt.clone()))
        && !acknowledged(outcome, 201, receipt)
    {
        return None;
    }
    let mut next = state.clone();
    next.objects
        .entry(intent.key.clone())
        .or_default()
        .push(intent.clone());
    Some(next)
}

fn receipt(intent: &Intent, offset: u64, generation: usize) -> Receipt {
    let length = intent.body.len() as u64;
    Receipt {
        request_id: intent.id.clone(),
        offset,
        length,
        total_length: offset + length,
        generation: generation as u64,
    }
}

fn acknowledged(outcome: &Outcome, status: u16, receipt: Receipt) -> bool {
    matches!(outcome, Outcome::Response { reply } if reply.status == status
        && serde_json::from_slice::<AppendReply>(&reply.bytes)
            .is_ok_and(|ack| ack.receipt == receipt && ack.replayed == (status == 200)))
}

fn rejected(outcome: &Outcome, status: u16, code: &str, message: Option<&str>) -> bool {
    matches!(outcome, Outcome::Response { reply } if reply.status == status
        && error(reply).is_some_and(|(actual, text)| actual == code
            && message.is_none_or(|expected| text == expected)))
}

fn read(
    state: &Model,
    key: &str,
    range: Option<&Range>,
    facts: &Facts<'_>,
    outcome: &Outcome,
) -> Option<Model> {
    let (reply, partial_body) = match outcome {
        Outcome::Response { reply } if !reply.complete && !facts.faulted => return None,
        Outcome::Response { reply } => (reply, !reply.complete),
        Outcome::Cancelled { visible: None } => return Some(state.clone()),
        Outcome::Cancelled {
            visible: Some(reply),
        } => (reply, true),
    };

    if facts.faulted && rejected(outcome, 502, "backend_error", None) {
        return Some(state.clone());
    }
    let Some(entries) = state.objects.get(key) else {
        if range.is_none() {
            // Axum suppresses the error body for HEAD as well as success.
            return (reply.status == 404 && reply.complete && reply.bytes.is_empty())
                .then(|| state.clone());
        }
        return rejected(outcome, 404, "not_found", None).then(|| state.clone());
    };
    let full: Vec<_> = entries
        .iter()
        .flat_map(|entry| entry.body.bytes())
        .collect();
    let length = full.len();
    let selected = match range {
        None | Some(Range::Full) => Some(0..length),
        Some(Range::Closed { start, end }) if *start < length && start <= end => {
            Some(*start..(end + 1).min(length))
        }
        Some(Range::From { start }) if *start < length => Some(*start..length),
        Some(Range::Suffix { count }) if *count > 0 => Some(length.saturating_sub(*count)..length),
        Some(_) => None,
    };
    let Some(selected) = selected else {
        return (rejected(outcome, 416, "invalid_range", None)
            && reply.content_range.as_deref() == Some(&format!("bytes */{length}")))
        .then(|| state.clone());
    };

    let partial = !matches!(range, None | Some(Range::Full));
    let content_range =
        partial.then(|| format!("bytes {}-{}/{length}", selected.start, selected.end - 1));
    let expected_bytes = if range.is_some() {
        &full[selected.clone()]
    } else {
        &[]
    };
    let bytes_match = if partial_body {
        expected_bytes.starts_with(&reply.bytes)
    } else {
        expected_bytes == reply.bytes
    };
    let tag = reply.etag.as_ref()?;
    if reply.status != (if partial { 206 } else { 200 })
        || reply.length.as_deref() != Some(&selected.len().to_string())
        || reply.content_range != content_range
        || !bytes_match
        || !tag.starts_with('"')
        || !tag.ends_with('"')
        || tag.len() < 3
    {
        return None;
    }
    for ((observed_key, generation), observed_tag) in &state.etags {
        if key == observed_key && ((*generation == entries.len()) != (tag == observed_tag)) {
            return None;
        }
    }
    let mut next = state.clone();
    next.etags
        .insert((key.to_owned(), entries.len()), tag.clone());
    Some(next)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredManifest {
    format: u32,
    generation: usize,
    length: u64,
    entries: Vec<StoredEntry>,
}

#[derive(PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEntry {
    request_id: String,
    offset: u64,
    length: u64,
    sha256: String,
    segment: String,
    expected_offset: Option<u64>,
}

fn check_publications(
    history: &[&Recorded],
    publications: &[Publication],
) -> Result<BTreeMap<u64, Receipt>, String> {
    let mut segments = BTreeMap::new();
    let mut manifests: BTreeMap<&str, (&str, StoredManifest)> = BTreeMap::new();
    let mut paths = BTreeMap::new();
    let mut committed = BTreeMap::new();
    for put in publications {
        let op = history.iter().find(|op| op.id == put.operation);
        let Some(Recorded {
            request: Request::Post(intent),
            invoked,
            finished,
            outcome,
            ..
        }) = op.copied()
        else {
            return Err(format!(
                "non-append published storage data at step {}",
                put.step
            ));
        };
        if put.step <= *invoked
            || (put.step > *finished
                && !matches!(outcome, Outcome::Cancelled { .. })
                && !retry(outcome))
        {
            return Err(format!(
                "publication outside operation interval at step {}",
                put.step
            ));
        }
        if put.resource == Resource::Segment {
            if segments.insert(put.path.as_str(), &put.bytes).is_some()
                || put.bytes.as_ref() != intent.body.as_bytes()
            {
                return Err(format!(
                    "segment overwrite or wrong payload at step {}",
                    put.step
                ));
            }
            continue;
        }
        let manifest: StoredManifest = serde_json::from_slice(&put.bytes)
            .map_err(|error| format!("invalid manifest published at step {}: {error}", put.step))?;
        let previous = manifests.get(put.path.as_str());
        let (entries, length) = previous.map_or((&[][..], 0), |(_, old)| {
            (old.entries.as_slice(), old.length)
        });
        if previous.is_some_and(|(key, _)| *key != intent.key)
            || paths
                .insert(intent.key.as_str(), put.path.as_str())
                .is_some_and(|path| path != put.path)
            || manifest.format != 1
            || manifest.generation != entries.len() + 1
            || manifest.entries.len() != manifest.generation
            || manifest.generation > CAPACITY
            || !manifest.entries.starts_with(entries)
        {
            return Err(format!(
                "manifest did not extend the durable prefix at step {}",
                put.step
            ));
        }
        let expected = receipt(intent, length, manifest.generation);
        let last = &manifest.entries[manifest.generation - 1];
        if manifest.length != expected.total_length
            || last.request_id != expected.request_id
            || last.offset != expected.offset
            || last.length != expected.length
            || last.expected_offset != intent.offset
            || intent.offset.is_some_and(|offset| offset != length)
            || last.sha256 != hex::encode(Sha256::digest(intent.body.as_bytes()))
            || segments
                .get(last.segment.as_str())
                .is_none_or(|bytes| bytes.as_ref() != intent.body.as_bytes())
            || entries
                .iter()
                .any(|entry| entry.request_id == last.request_id)
            || committed.insert(put.operation, expected).is_some()
        {
            return Err(format!(
                "invalid intent, receipt, or segment published at step {}",
                put.step
            ));
        }
        manifests.insert(&put.path, (&intent.key, manifest));
    }
    Ok(committed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn response(status: u16, bytes: Vec<u8>) -> Reply {
        Reply {
            status,
            length: Some(bytes.len().to_string()),
            content_range: None,
            etag: None,
            bytes,
            complete: true,
        }
    }

    fn read(id: u64, invoked: u64, headers: u64, finished: u64, body: &str) -> Recorded {
        let mut reply = response(200, body.as_bytes().to_vec());
        reply.etag = Some(format!("\"generation-{}\"", body.len()));
        Recorded {
            id,
            request: Request::Get {
                key: "log".into(),
                range: Range::Full,
            },
            invoked,
            headers_at: Some(headers),
            finished,
            outcome: Outcome::Response { reply },
        }
    }

    fn post(id: u64, token: &str, invoked: u64, finished: u64) -> Recorded {
        let ack = json!({
            "replayed":false,
            "receipt":{"request_id":token,"offset":id,"length":1,"total_length":id+1,"generation":id+1}
        });
        Recorded {
            id,
            request: Request::Post(Intent {
                key: "log".into(),
                id: token.into(),
                body: token.into(),
                offset: None,
            }),
            invoked,
            headers_at: Some(finished),
            finished,
            outcome: Outcome::Response {
                reply: response(201, serde_json::to_vec(&ack).unwrap()),
            },
        }
    }

    fn publications() -> Vec<Publication> {
        let segment = |id, token: &'static str, step| Publication {
            step,
            operation: id,
            path: token.into(),
            resource: Resource::Segment,
            bytes: token.into(),
        };
        let entry = |token: &str, offset| {
            json!({
                "request_id": token, "offset": offset, "length": 1,
                "sha256": hex::encode(Sha256::digest(token.as_bytes())),
                "segment": token, "expected_offset": null,
            })
        };
        let manifest = |id, entries: Vec<Value>, step| {
            Publication {
            step,
            operation: id,
            path: "manifest".into(),
            resource: Resource::Manifest,
            bytes: serde_json::to_vec(&json!({
                "format": 1, "generation": entries.len(), "length": entries.len(), "entries": entries,
            })).unwrap().into(),
        }
        };
        vec![
            segment(0, "a", 2),
            manifest(0, vec![entry("a", 0)], 3),
            segment(1, "b", 9),
            manifest(1, vec![entry("a", 0), entry("b", 1)], 14),
        ]
    }

    #[test]
    fn read_must_be_linearizable_when_headers_arrive() {
        let a = post(0, "a", 1, 5);
        let b = post(1, "b", 8, 15);
        let early_headers = read(2, 6, 7, 19, "ab");
        let late_headers = read(2, 6, 16, 19, "ab");
        let writes = publications();
        let verify = |reader| {
            check(
                &[&a, &b, reader],
                &writes,
                &BTreeSet::new(),
                &BTreeSet::new(),
            )
            .unwrap()
        };
        let result = verify(&early_headers);
        assert!(result.durability_error.is_none());
        assert_eq!(result.verdict, Verdict::NonLinearizable);
        assert!(matches!(
            verify(&late_headers).verdict,
            Verdict::Linearizable(_)
        ));
    }

    #[test]
    fn cancelled_append_can_publish_after_a_reader_sees_the_prior_generation() {
        let a = post(0, "a", 1, 5);
        let mut b = post(1, "b", 8, 10);
        b.headers_at = None;
        b.outcome = Outcome::Cancelled { visible: None };
        let old = read(2, 11, 12, 13, "a");
        let final_read = read(3, 15, 16, 17, "ab");
        let writes = publications();
        let history = [&a, &b, &old, &final_read];
        let verify = |writes| check(&history, writes, &BTreeSet::new(), &BTreeSet::new()).unwrap();
        let result = verify(&writes);
        assert!(result.durability_error.is_none());
        assert_eq!(result.verdict, Verdict::Linearizable(vec![0, 2, 1, 3]));
        assert_eq!(verify(&writes[..3]).verdict, Verdict::NonLinearizable);
    }
}
