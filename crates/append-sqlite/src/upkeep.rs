//! Checkpoints, compaction, and removal of data that nothing needs any more.
//!
//! Removal is safe against everything that runs at the same time by its order. It first
//! publishes the position before which states can no longer be opened, and only then
//! reads which branches exist. A branch is listed before it checks that position. So
//! either the collector sees the branch, or the branch sees that it came too late.
use crate::{
    hlc,
    journal::{
        add, base, checkpoints, find, format, list, load, put, replay, retire, save, unique,
        upload, At, Branch, Conflict, Format, Gone, Header, State, BLOCK, PART,
    },
    volume::Volume,
};
use anyhow::{bail, ensure, Result};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use s3_proxy_client::append::AppendClient;
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    time::Duration,
};
use tokio::sync::Mutex;

/// Blocks that one commit moves. Readers and writers wait for it only briefly.
const MOVE: usize = 4 * 1024 * 1024 / BLOCK;
/// A branch that is not finished after this long was interrupted.
const UNFINISHED: u64 = 60 * 60 * 1000;

/// What maintenance did.
#[derive(Debug, Default)]
pub struct Report {
    /// Bytes copied from scattered or mostly obsolete objects into new ones.
    pub moved: u64,
    /// Objects removed.
    pub removed: usize,
    /// The first position that can still be branched.
    pub floor: u64,
    /// The append service does not allow removal. Start it with `--allow-retire`.
    pub unsupported: bool,
    /// Nothing was removed because a branch is being created. An interrupted one is
    /// ignored after an hour.
    pub postponed: bool,
}

/// It is unknown what an unfinished branch needs.
#[derive(Debug)]
struct Unfinished;

impl fmt::Display for Unfinished {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a branch is being created")
    }
}

impl std::error::Error for Unfinished {}

pub fn check_name(name: &str) -> Result<()> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
    ensure!(
        (1..=128).contains(&name.len()) && name.bytes().all(valid),
        "a database name has 1-128 ASCII letters, digits, dots, underscores and hyphens"
    );
    Ok(())
}

async fn create_with(client: &AppendClient, name: &str, format: Format) -> Result<()> {
    let body = serde_json::to_vec(&format)?.into();
    let key = format!("{}/format", base(name));
    match put(client, &key, &unique(), body, Some(0)).await {
        Err(error) if error.is::<Conflict>() => bail!("{name} exists already"),
        result => result,
    }
}

/// Create an empty database. Fails if the name was ever used.
pub async fn create(client: &AppendClient, name: &str) -> Result<()> {
    check_name(name)?;
    let format = Format {
        version: 1,
        parent: None,
        start: None,
    };
    create_with(client, name, format).await
}

pub async fn exists(client: &AppendClient, name: &str) -> Result<bool> {
    check_name(name)?;
    Ok(format(client, &base(name)).await?.is_some())
}

/// Create a database with the contents that another has, or had. Copies no data.
/// Returns the position it starts from.
pub async fn branch(client: &AppendClient, from: &str, name: &str, at: At) -> Result<u64> {
    check_name(from)?;
    check_name(name)?;
    let (parent, child) = (base(from), base(name));
    let started = hlc::next().ms();
    let (taken, state) = tokio::join!(format(client, &child), find(client, &parent, at));
    ensure!(taken?.is_none(), "{name} exists already");
    let Some(mut state) = state? else {
        bail!("there is no database {from}");
    };
    ensure!(!state.deleted, "this database was deleted");
    let seq = state.seq;
    let branches = format!("{parent}/branches");
    let entry = |cancelled| Branch {
        name: name.to_owned(),
        seq,
        time_ms: started,
        cancelled,
    };
    let mut latest = state.clone();
    let used = state.used();
    state.retain(|i, _| used.contains(&i));
    (state.offset, state.floor, state.collected) = (0, seq, seq);
    state.lease = None;
    // The child is not there yet, so its first checkpoint can already be on the way.
    let (listed, start) = tokio::join!(
        async {
            add(client, &branches, &entry(false)).await?;
            let late = match replay(client, &parent, &mut latest, At::Latest).await {
                // Maintenance has removed what follows.
                Err(error) if error.is::<Gone>() => {
                    latest = load(client, &parent, At::Latest).await?;
                    latest.floor > seq
                }
                result => {
                    result?;
                    latest.floor > seq
                }
            };
            if late {
                add(client, &branches, &entry(true)).await?;
                bail!(Gone);
            }
            Ok(())
        },
        upload(client, &child, &state)
    );
    if let Err(error) = listed {
        // Nothing names it, so nobody else would ever remove it.
        if let Ok(start) = start {
            let _ = retire(client, &start.key).await;
        }
        return Err(error);
    }
    let start = start?;
    ensure!(
        hlc::wall() < started + UNFINISHED / 2,
        "creating the branch took too long"
    );
    let format = Format {
        version: 1,
        parent: Some((from.to_owned(), seq)),
        start: Some(start),
    };
    create_with(client, name, format).await?;
    Ok(seq)
}

/// Delete a database. Branches of it stay as they are. Its name cannot be used again.
pub async fn delete(client: &AppendClient, name: &str) -> Result<Report> {
    ensure!(exists(client, name).await?, "there is no database {name}");
    let mut volume = Volume::open(client, name, 0).await?;
    let gate = Mutex::default();
    update(&mut volume, &gate, |_| Header {
        deleted: true,
        ..Header::default()
    })
    .await?;
    collect(client, name, volume, Duration::ZERO, &gate).await
}

/// Commit something that does not depend on the contents, whoever else is writing.
async fn update(
    volume: &mut Volume,
    gate: &Mutex<()>,
    header: impl Fn(&State) -> Header,
) -> Result<()> {
    let _turn = gate.lock().await;
    volume.follow().await?;
    loop {
        let header = header(&volume.state);
        match volume.publish(header, &BTreeMap::new()).await {
            Err(error) if error.is::<Conflict>() => volume.follow().await?,
            result => return result,
        }
    }
}

/// Do all maintenance. States that were current less than `keep` ago stay available for
/// `branch`, and for transactions that are still reading them.
pub async fn maintain(client: &AppendClient, name: &str, keep: Duration) -> Result<Report> {
    maintain_with(client, name, keep, &Mutex::default()).await
}

/// Do all maintenance while writers in this process hold `gate` for each commit.
/// Otherwise busy ones would never let a commit of the maintenance through.
pub async fn maintain_with(
    client: &AppendClient,
    name: &str,
    keep: Duration,
    gate: &Mutex<()>,
) -> Result<Report> {
    ensure!(exists(client, name).await?, "there is no database {name}");
    let mut volume = Volume::open(client, name, 2 * MOVE * BLOCK).await?;
    let moved = compact(&mut volume, gate).await?;
    let report = collect(client, name, volume, keep, gate).await?;
    Ok(Report { moved, ..report })
}

/// Copy blocks from complete journal objects, and from data objects that are mostly
/// obsolete, into dense data objects in the order of the file.
async fn compact(volume: &mut Volume, gate: &Mutex<()>) -> Result<u64> {
    let mut live: BTreeMap<u32, u32> = BTreeMap::new();
    for (_, place) in volume.state.map.iter() {
        *live.entry(place.object).or_default() += BLOCK as u32;
    }
    let own = format!("{}/", volume.base());
    let sparse = |object: u32, live: u32| {
        let object = &volume.state.objects[object as usize];
        let journal = object
            .key
            .strip_prefix(&*own)
            .is_some_and(|key| key.starts_with("journal/"));
        let complete = object.born / crate::journal::PAGE < volume.state.seq / crate::journal::PAGE;
        object.key.starts_with(&*own) && complete && (journal || live < object.length / 2)
    };
    live.retain(|&object, live| sparse(object, *live));
    // Copying little would free little and start over soon.
    if live.values().map(|&n| n as usize).sum::<usize>() < PART && live.len() < 64 {
        return Ok(0);
    }
    // Objects can be renumbered on the way, so remember them by name.
    let sources: HashSet<String> = live
        .keys()
        .map(|&i| volume.state.objects[i as usize].key.to_string())
        .collect();
    let mut moved = 0;
    let mut next = 0;
    loop {
        let batch = scattered(&volume.state, &sources, next);
        if batch.is_empty() {
            return Ok(moved);
        }
        // Get what is probably needed into memory before others have to wait.
        volume.read_blocks(&batch).await?;
        let _turn = gate.lock().await;
        volume.refresh().await?;
        let batch = scattered(&volume.state, &sources, next);
        let Some(&last) = batch.last() else {
            return Ok(moved);
        };
        let contents = volume.read_blocks(&batch).await?;
        let contents: BTreeMap<u32, Bytes> = batch.into_iter().zip(contents).collect();
        let bytes = (contents.len() * BLOCK) as u64;
        let header = Header {
            size: volume.state.size,
            upkeep: true,
            ..Header::default()
        };
        match volume.publish(header, &contents).await {
            Ok(()) => (moved, next) = (moved + bytes, last + 1),
            // Another process may have changed these blocks. Read them again.
            Err(error) if error.is::<Conflict>() => {}
            Err(error) => return Err(error),
        }
    }
}

/// The next blocks from `first` that are stored in these objects.
fn scattered(state: &State, sources: &HashSet<String>, first: u32) -> Vec<u32> {
    let numbers: HashSet<u32> = (0u32..)
        .zip(&state.objects)
        .filter(|(_, object)| sources.contains(&*object.key))
        .map(|(i, _)| i)
        .collect();
    let blocks = state.map.iter_from(first);
    let blocks = blocks.filter(|(_, place)| numbers.contains(&place.object));
    blocks.map(|(block, _)| block).take(MOVE).collect()
}

/// Objects under `prefix` that a branch in `parent`, or a branch of that, still needs.
async fn needed(
    client: &AppendClient,
    parent: &str,
    prefix: &str,
    found: &mut HashSet<String>,
) -> Result<()> {
    let branches: Vec<Branch> = list(client, &format!("{parent}/branches")).await?;
    let cancelled = branches.iter().filter(|branch| branch.cancelled);
    let cancelled: HashSet<_> = cancelled
        .map(|b| (b.name.clone(), b.seq, b.time_ms))
        .collect();
    for branch in branches {
        if cancelled.contains(&(branch.name.clone(), branch.seq, branch.time_ms)) {
            continue;
        }
        let child = base(&branch.name);
        let finished = format(client, &child).await?;
        let state = match finished {
            // Another database can have got the name first.
            Some(format) if format.parent != Some((name(parent), branch.seq)) => continue,
            Some(_) => oldest(client, &child).await?,
            None if hlc::wall() > branch.time_ms + UNFINISHED => continue,
            None => match load(client, parent, At::Commit(branch.seq)).await {
                Err(error) if error.is::<Gone>() => bail!(Unfinished),
                result => result?,
            },
        };
        let used = state.used();
        let used = (0u32..)
            .zip(&state.objects)
            .filter(|(i, _)| used.contains(i));
        let used = used.map(|(_, object)| object.key.to_string());
        found.extend(used.filter(|key| key.starts_with(prefix)));
        Box::pin(needed(client, &child, prefix, found)).await?;
    }
    Ok(())
}

/// The first state of a volume that is still kept.
async fn oldest(client: &AppendClient, base: &str) -> Result<State> {
    let mut attempt = 0;
    loop {
        let floor = load(client, base, At::Latest).await?.floor;
        match load(client, base, At::Commit(floor)).await {
            // Its own maintenance can move the position meanwhile.
            Err(error) if error.is::<Gone>() && attempt < 5 => attempt += 1,
            result => return result,
        }
    }
}

fn name(base: &str) -> String {
    base.rsplit('/').next().unwrap_or_default().to_owned()
}

async fn collect(
    client: &AppendClient,
    name: &str,
    mut volume: Volume,
    keep: Duration,
    gate: &Mutex<()>,
) -> Result<Report> {
    let base = base(name);
    let mut entries = checkpoints(client, &base).await?;
    if entries
        .last()
        .is_none_or(|last| last.seq < volume.state.seq)
    {
        save(client, &base, &volume.state).await?;
        entries = checkpoints(client, &base).await?;
    }
    // A state between two checkpoints was replaced before the second was stored.
    let limit = hlc::wall().saturating_sub(keep.as_millis() as u64);
    let floor = entries.iter().rfind(|entry| entry.time_ms <= limit);
    let mut report = Report {
        floor: volume.state.floor,
        ..Report::default()
    };
    let Some(floor) = floor.map(|entry| entry.seq) else {
        return Ok(report);
    };
    if floor <= volume.state.collected {
        return Ok(report);
    }
    if !retire(client, &format!("{base}/unused")).await? {
        report.unsupported = true;
        return Ok(report);
    }
    let deleted = volume.state.deleted;
    update(&mut volume, gate, |state| Header {
        size: state.size,
        floor: Some(floor),
        upkeep: !deleted,
        deleted,
        ..Header::default()
    })
    .await?;
    let old = load(client, &base, At::Commit(floor)).await?;
    let prefix = format!("{base}/");
    let mut pinned = HashSet::new();
    match needed(client, &base, &prefix, &mut pinned).await {
        Err(error) if error.is::<Unfinished>() => {
            report.postponed = true;
            return Ok(report);
        }
        result => result?,
    }
    let used = old.used();
    // The journal object that `floor` is in, unless it is the first commit of one.
    let current = crate::journal::page(&base, floor);
    let mut kept = HashSet::new();
    let mut unused = Vec::new();
    for (i, object) in (0u32..).zip(&old.objects) {
        if !object.key.starts_with(&*prefix) {
            continue;
        }
        if used.contains(&i) || pinned.contains(&*object.key) || *object.key == *current {
            kept.insert(object.key.to_string());
        } else {
            unused.push(object.key.to_string());
        }
    }
    let past = entries.iter().filter(|entry| entry.seq < floor);
    let past = past.filter(|entry| entry.seq >= volume.state.collected);
    unused.extend(past.map(|entry| entry.key.clone()));
    report.floor = floor;
    report.removed = unused.len();
    let removals = unused.into_iter().map(|key| {
        let client = client.clone();
        async move { retire(&client, &key).await }
    });
    stream::iter(removals)
        .buffer_unordered(16)
        .try_collect::<Vec<_>>()
        .await?;
    update(&mut volume, gate, |state| {
        let used = state.used();
        let used = (0u32..)
            .zip(&state.objects)
            .filter(|(i, _)| used.contains(i));
        let used: HashSet<&str> = used.map(|(_, object)| &*object.key).collect();
        Header {
            size: state.size,
            collected: Some(floor),
            kept: kept
                .iter()
                .filter(|key| !used.contains(key.as_str()))
                .cloned()
                .collect(),
            upkeep: !deleted,
            deleted,
            ..Header::default()
        }
    })
    .await?;
    Ok(report)
}
