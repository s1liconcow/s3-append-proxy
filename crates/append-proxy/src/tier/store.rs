use super::{
    manifests::{Cache, Record},
    Applied, Command, DrainRecord, Limits,
};
use crate::{core_error, AppendReply, ProxyError};
use anyhow::{ensure, Context, Result};
use append_core::{
    plan_receipt, AppendError, AppendInput, Entry as LogEntry, Manifest, ReceiptPlan,
};
use bytes::Bytes;
use protobuf::Message as _;
use raft::prelude::{ConfState, Entry, EntryType, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use rusqlite::{params, Connection, OptionalExtension, Params, Row};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

#[derive(Clone)]
pub(super) struct Store {
    db: Arc<Mutex<Connection>>,
    cache: Arc<Mutex<Cache>>,
    meta: Arc<Mutex<Meta>>,
    /// Whether the database can outlive this process or feed a follower. If
    /// not, it holds only what a request can still ask for, and committed
    /// manifests may be newer in the cache. A failure ends such a shard, so
    /// there is nothing to roll back either.
    durable: bool,
    voters: Vec<u64>,
    limits: Limits,
}

/// A replica runs on one thread at a time, so nobody ever waits here. After a
/// panic it is not used again.
fn lock<T>(part: &Mutex<T>) -> MutexGuard<'_, T> {
    part.lock().expect("the replica did not panic")
}

/// The row of the same name, and the log entries that wait to be applied.
/// Raft asks for these several times a round.
#[derive(Clone, Default)]
struct Meta {
    hard: HardState,
    applied: u64,
    base: u64,
    base_term: u64,
    size: u64,
    last: u64,
    unapplied: VecDeque<Entry>,
}

impl Meta {
    fn load(db: &Connection) -> Result<Self> {
        let (hard, mut meta) = db.fetch(
            "SELECT hard, applied, base, base_term, size,
                 coalesce((SELECT max(idx) FROM log), base) FROM meta",
            [],
            |row| {
                let meta = Self {
                    applied: row.get(1)?,
                    base: row.get(2)?,
                    base_term: row.get(3)?,
                    size: row.get(4)?,
                    last: row.get(5)?,
                    ..Self::default()
                };
                Ok((row.get::<_, Vec<u8>>(0)?, meta))
            },
        )?;
        meta.hard = HardState::parse_from_bytes(&hard)?;
        Ok(meta)
    }

    fn row(&self) -> (&HardState, u64, u64, u64, u64) {
        (
            &self.hard,
            self.applied,
            self.base,
            self.base_term,
            self.size,
        )
    }

    fn save(&self, db: &Connection) -> Result<()> {
        let (hard, applied, base, base_term, size) = self.row();
        db.run(
            "UPDATE meta SET hard = ?1, applied = ?2, base = ?3, base_term = ?4, size = ?5",
            params![hard.write_to_bytes()?, applied, base, base_term, size],
        )?;
        Ok(())
    }
}

type ObjectRow = (String, Vec<u8>, u64);
type PayloadRow = (String, u64, Vec<u8>);

#[derive(Serialize, Deserialize)]
struct SnapshotData {
    objects: Vec<ObjectRow>,
    pending: Vec<PayloadRow>,
    size: u64,
}

const LOG_TAIL: u64 = 16;
/// Room for every statement that a request, a Raft round or a drain runs.
const STATEMENTS: usize = 48;

impl Store {
    pub(super) fn open(
        path: Option<&Path>,
        voters: Vec<u64>,
        limits: Limits,
        identity: &str,
    ) -> Result<Self> {
        let db = match path {
            Some(path) => Connection::open(path)?,
            None => Connection::open_in_memory()?,
        };
        db.set_prepared_statement_cache_capacity(STATEMENTS);
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta (
                 id INTEGER PRIMARY KEY CHECK (id = 0), identity TEXT NOT NULL,
                 hard BLOB NOT NULL, applied INTEGER NOT NULL,
                 base INTEGER NOT NULL, base_term INTEGER NOT NULL, size INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, entry BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS objects (key TEXT PRIMARY KEY, manifest BLOB NOT NULL, archived INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS pending (
                 key TEXT NOT NULL, generation INTEGER NOT NULL, payload BLOB NOT NULL,
                 PRIMARY KEY (key, generation)
             );",
        )?;
        db.execute(
            "INSERT OR IGNORE INTO meta VALUES (0, ?1, x'', 0, 0, 0, 0)",
            [identity],
        )?;
        let saved: String = db.query_row("SELECT identity FROM meta", [], |row| row.get(0))?;
        ensure!(
            saved == identity,
            "replica data belongs to a different node or cluster configuration"
        );
        Ok(Self {
            meta: Arc::new(Mutex::new(Meta::load(&db)?)),
            db: Arc::new(Mutex::new(db)),
            cache: Arc::new(Mutex::new(Cache::new(limits.state))),
            durable: path.is_some() || voters.len() > 1,
            voters,
            limits,
        })
    }

    fn conf(&self) -> ConfState {
        ConfState::from((self.voters.clone(), Vec::new()))
    }

    pub(super) fn applied(&self) -> u64 {
        lock(&self.meta).applied
    }

    /// Run `work` in one transaction, or as part of the current one. Nothing
    /// of it may be told to anyone before this returns.
    pub(super) fn atomically<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if !self.durable || !lock(&self.db).is_autocommit() {
            return work();
        }
        let before = lock(&self.meta).clone();
        lock(&self.db).run("BEGIN", [])?;
        let result = work().and_then(|value| {
            let db = lock(&self.db);
            let meta = lock(&self.meta);
            // A round of reads writes nothing, and so needs no sync.
            if meta.row() != before.row() {
                meta.save(&db)?;
            }
            db.run("COMMIT", [])?;
            Ok(value)
        });
        if result.is_err() {
            let db = lock(&self.db);
            if !db.is_autocommit() {
                db.run("ROLLBACK", [])?;
            }
            lock(&self.cache).clear();
            *lock(&self.meta) = before;
        }
        result
    }

    pub(super) fn persist(
        &self,
        snapshot: Option<&Snapshot>,
        entries: &[Entry],
        hard: Option<&HardState>,
    ) -> Result<()> {
        if snapshot.is_none() && entries.is_empty() && hard.is_none() {
            return Ok(());
        }
        self.atomically(|| self.write(snapshot, entries, hard))
    }

    fn write(
        &self,
        snapshot: Option<&Snapshot>,
        entries: &[Entry],
        hard: Option<&HardState>,
    ) -> Result<()> {
        let db = lock(&self.db);
        let mut state = lock(&self.meta);
        if let Some(snapshot) = snapshot {
            let meta = snapshot.get_metadata();
            ensure!(
                meta.get_conf_state() == &self.conf(),
                "snapshot changed fixed voter membership"
            );
            let data: SnapshotData = bincode::deserialize(snapshot.get_data())?;
            ensure!(
                data.size <= self.limits.state as u64,
                "snapshot exceeds configured state quota"
            );
            lock(&self.cache).clear();
            db.execute_batch("DELETE FROM log; DELETE FROM pending; DELETE FROM objects;")?;
            {
                let mut objects = db.prepare_cached("INSERT INTO objects VALUES (?1, ?2, ?3)")?;
                for (key, manifest, archived) in data.objects {
                    objects.execute(params![key, manifest, archived])?;
                }
                let mut pending = db.prepare_cached("INSERT INTO pending VALUES (?1, ?2, ?3)")?;
                for (key, generation, payload) in data.pending {
                    pending.execute(params![key, generation, payload])?;
                }
            }
            state.applied = meta.index;
            state.base = meta.index;
            state.base_term = meta.term;
            state.last = meta.index;
            state.size = data.size;
            state.unapplied.clear();
        }
        if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
            if first.index <= state.last {
                db.run("DELETE FROM log WHERE idx >= ?1", [first.index])?;
                state.unapplied.retain(|entry| entry.index < first.index);
            }
            if self.durable {
                let mut insert = db.prepare_cached("INSERT INTO log VALUES (?1, ?2, ?3)")?;
                for entry in entries {
                    insert.execute(params![entry.index, entry.term, entry.write_to_bytes()?])?;
                }
            }
            state.unapplied.extend(entries.iter().cloned());
            state.last = last.index;
        }
        if let Some(hard) = hard {
            state.hard = hard.clone();
        }
        Ok(())
    }

    pub(super) fn persist_commit(&self, commit: u64) -> Result<()> {
        self.atomically(|| {
            lock(&self.meta).hard.commit = commit;
            Ok(())
        })
    }

    pub(super) fn apply(&self, entries: Vec<Entry>) -> Result<Vec<(u64, u64, Applied)>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        self.atomically(|| self.apply_entries(entries))
    }

    fn apply_entries(&self, entries: Vec<Entry>) -> Result<Vec<(u64, u64, Applied)>> {
        let db = lock(&self.db);
        let mut cache = lock(&self.cache);
        let mut meta = lock(&self.meta);
        let mut replies = Vec::new();
        let last_term = entries.last().map_or(0, |entry| entry.term);
        for entry in entries {
            ensure!(
                entry.index == meta.applied + 1,
                "noncontiguous committed entries"
            );
            ensure!(
                entry.get_entry_type() == EntryType::EntryNormal,
                "unexpected membership change"
            );
            if !entry.get_data().is_empty() {
                let command = bincode::deserialize(entry.get_data())?;
                replies.push((
                    entry.index,
                    entry.term,
                    self.apply_command(&db, &mut cache, &mut meta.size, command)?,
                ));
            }
            meta.applied = entry.index;
            while (meta.unapplied.front()).is_some_and(|next| next.index <= entry.index) {
                meta.unapplied.pop_front();
            }
        }
        if !self.durable {
            (meta.base, meta.base_term) = (meta.applied, last_term);
        } else if meta.applied >= meta.base + LOG_TAIL * 2 {
            let keep_from = meta.applied - LOG_TAIL;
            meta.base_term =
                db.fetch("SELECT term FROM log WHERE idx = ?1", [keep_from], |row| {
                    row.get(0)
                })?;
            db.run("DELETE FROM log WHERE idx <= ?1", [keep_from])?;
            meta.base = keep_from;
        }
        Ok(replies)
    }

    fn apply_command(
        &self,
        tx: &Connection,
        cache: &mut Cache,
        used: &mut u64,
        command: Command,
    ) -> Result<Applied> {
        match command {
            Command::Append {
                key,
                request_id,
                payload,
                expected_offset,
            } => {
                if payload.len() > self.limits.append {
                    return Ok(Err(ProxyError::TooLarge));
                }
                if let Err(error) = append_core::validate_object_key(&key) {
                    return Ok(Err(core_error(error)));
                }
                let old = record(tx, cache, &key)?;
                if old.as_ref().is_some_and(|old| old.manifest.generation == 0) {
                    return Ok(Err(ProxyError::Retired));
                }
                let new_object = old.is_none();
                let old_size = old.as_ref().map_or(0, |old| old.encoded().len());
                let old = match old {
                    Some(old) => old,
                    None => Arc::new(Record::new(Manifest::default())?),
                };
                let input = AppendInput::from_bytes(&key, &request_id, &payload, expected_offset);
                let plan = old
                    .validate()
                    .and_then(|()| plan(&old.manifest, &input, self.limits.entries));
                let receipt = match plan {
                    Ok(ReceiptPlan::Existing(receipt)) => {
                        return Ok(Ok(Some(AppendReply {
                            receipt,
                            replayed: true,
                        })))
                    }
                    Ok(ReceiptPlan::Commit(receipt)) => receipt,
                    Err(error) => return Ok(Err(core_error(error))),
                };
                // Only a reader that still holds the old record forces a copy.
                // The cache gets the new one after it was stored.
                cache.remove(&key);
                let mut next = Arc::unwrap_or_clone(old);
                next.push(LogEntry::from_commit(&input, &receipt))?;
                let encoded = next.encoded();
                let extra_object = if new_object { record_cost(&key, 0) } else { 0 };
                let next_size = *used - old_size as u64
                    + encoded.len() as u64
                    + record_cost(&key, payload.len())
                    + extra_object;
                if encoded.len() > self.limits.manifest || next_size > self.limits.state as u64 {
                    if !new_object {
                        // The cache may have had the only current version.
                        next.pop()?;
                        remember(tx, cache, &key, Arc::new(next))?;
                    }
                    return Ok(Err(ProxyError::Full));
                }
                if new_object || self.durable {
                    tx.run(
                        "INSERT INTO objects VALUES (?1, ?2, 0) ON CONFLICT(key) DO UPDATE SET manifest=excluded.manifest",
                        params![key, encoded],
                    )?;
                    next.saved();
                }
                tx.run(
                    "INSERT INTO pending VALUES (?1, ?2, ?3)",
                    params![key, receipt.generation, payload.as_ref()],
                )?;
                *used = next_size;
                remember(tx, cache, &key, Arc::new(next))?;
                Ok(Ok(Some(AppendReply {
                    receipt,
                    replayed: false,
                })))
            }
            Command::Archived { key, generation } => {
                Self::confirm_archive(tx, used, &key, generation, generation)
            }
            Command::ArchivedBatch { key, first, last } => {
                Self::confirm_archive(tx, used, &key, first, last)
            }
            Command::Retire {
                key,
                etag,
                require_archived,
            } => {
                let marker = serde_json::to_vec(&Manifest::default())?;
                let Some(record) = record(tx, cache, &key)? else {
                    if etag.is_some() {
                        return Ok(Err(ProxyError::Precondition));
                    }
                    let cost = record_cost(&key, marker.len());
                    if *used + cost > self.limits.state as u64 {
                        return Ok(Err(ProxyError::Full));
                    }
                    tx.run(
                        "INSERT INTO objects VALUES (?1, ?2, 0)",
                        params![key, marker],
                    )?;
                    *used += cost;
                    return Ok(Ok(None));
                };
                if record.manifest.generation == 0 {
                    return Ok(Ok(None));
                }
                if Some(record.etag()) != etag.as_deref() {
                    return Ok(Err(ProxyError::Precondition));
                }
                if require_archived && archived(tx, &key)? != Some(record.manifest.generation) {
                    return Ok(Err(ProxyError::Unavailable));
                }
                let (count, pending): (u64, u64) = tx.fetch(
                    "SELECT count(*), coalesce(sum(length(payload)), 0) FROM pending WHERE key = ?1",
                    [&key], |r| Ok((r.get(0)?, r.get(1)?)))?;
                let freed = record.encoded().len() as u64 + pending + count * record_cost(&key, 0)
                    - marker.len() as u64;
                cache.remove(&key);
                tx.run("DELETE FROM pending WHERE key = ?1", [&key])?;
                tx.run(
                    "UPDATE objects SET manifest = ?2, archived = 0 WHERE key = ?1",
                    params![key, marker],
                )?;
                *used -= freed;
                Ok(Ok(None))
            }
            Command::ImportArchive { key, manifest } => {
                // Concurrent first accesses may both fetch S3. Only the first
                // import can initialize the key; later imports preserve local work.
                if archived(tx, &key)?.is_some() {
                    return Ok(Ok(None));
                }
                manifest.validate()?;
                let encoded = serde_json::to_vec(&manifest)?;
                let cost = record_cost(&key, encoded.len());
                if encoded.len() > self.limits.manifest || *used + cost > self.limits.state as u64 {
                    return Ok(Err(ProxyError::Full));
                }
                tx.run(
                    "INSERT INTO objects VALUES (?1, ?2, ?3)",
                    params![key, encoded, manifest.generation],
                )?;
                *used += cost;
                Ok(Ok(None))
            }
        }
    }

    pub(super) fn contains(&self, key: &str) -> Result<bool> {
        Ok(lock(&self.db).fetch(
            "SELECT EXISTS(SELECT 1 FROM objects WHERE key = ?1)",
            [key],
            |row| row.get(0),
        )?)
    }

    pub(super) fn record(&self, key: &str) -> Result<Option<Arc<Record>>> {
        record(&lock(&self.db), &mut lock(&self.cache), key)
    }

    pub(super) fn manifest(&self, key: &str) -> Result<Option<Manifest>> {
        Ok(self.record(key)?.map(|record| record.manifest.clone()))
    }

    pub(super) fn local_state(&self, key: &str) -> Result<Option<(Manifest, u64)>> {
        Ok(self.manifest(key)?.zip(archived(&lock(&self.db), key)?))
    }

    pub(super) fn pending(&self, key: &str, generation: u64) -> Result<Option<Bytes>> {
        let db = lock(&self.db);
        Ok(db
            .fetch(
                "SELECT payload FROM pending WHERE key = ?1 AND generation = ?2",
                params![key, generation],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?
            .map(Bytes::from))
    }

    // Keep the single-record operation used by the retained verification adapter.
    pub(super) fn next_drain(&self, after: &str) -> Result<Option<DrainRecord>> {
        Ok(self
            .next_drain_batch(after, 0, 1)?
            .and_then(|mut batch| batch.pop()))
    }

    pub(super) fn next_drain_batch(
        &self,
        after: &str,
        max_bytes: usize,
        max_records: usize,
    ) -> Result<Option<Vec<DrainRecord>>> {
        let db = lock(&self.db);
        let row = db
            .fetch(
                "SELECT o.key, o.archived
             FROM pending p JOIN objects o ON o.key = p.key AND p.generation = o.archived + 1
             WHERE p.key > ?1 ORDER BY p.key LIMIT 1",
                [after],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?)),
            )
            .optional()?;
        let Some((key, archived)) = row else {
            return Ok(None);
        };
        let record = record(&db, &mut lock(&self.cache), &key)?
            .context("pending payload without a manifest")?;
        let manifest = &record.manifest;
        let mut query = db.prepare_cached(
            "SELECT generation, length(payload), payload FROM pending
             WHERE key = ?1 AND generation > ?2 ORDER BY generation LIMIT ?3",
        )?;
        let mut rows = query.query(params![key, archived, max_records])?;
        let mut bytes = 0;
        let mut batch = Vec::new();
        while let Some(row) = rows.next()? {
            let length: usize = row.get(1)?;
            if !batch.is_empty() && bytes + length > max_bytes {
                break;
            }
            let generation: u64 = row.get(0)?;
            ensure!(
                generation == archived + batch.len() as u64 + 1,
                "noncontiguous pending payloads"
            );
            let index = generation as usize - 1;
            let entry = manifest
                .entries
                .get(index)
                .context("pending payload missing from manifest")?;
            batch.push(DrainRecord {
                key: key.clone(),
                receipt: manifest.receipt(index),
                expected_offset: entry.expected_offset,
                sha256: entry.sha256.clone(),
                payload: Bytes::from(row.get::<_, Vec<u8>>(2)?),
            });
            bytes += length;
        }
        Ok(Some(batch))
    }

    fn confirm_archive(
        tx: &Connection,
        used: &mut u64,
        key: &str,
        first: u64,
        last: u64,
    ) -> Result<Applied> {
        let Some(archived) = archived(tx, key)? else {
            return Ok(Err(ProxyError::Corrupt));
        };
        if last <= archived {
            return Ok(Ok(None));
        }
        if first == 0 || first > last || first > archived + 1 {
            return Ok(Err(ProxyError::Corrupt));
        }
        let (count, bytes): (u64, u64) = tx.fetch(
            "SELECT count(*), coalesce(sum(length(payload)), 0) FROM pending
             WHERE key = ?1 AND generation > ?2 AND generation <= ?3",
            params![key, archived, last],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if count != last - archived {
            return Ok(Err(ProxyError::Corrupt));
        }
        tx.run(
            "DELETE FROM pending WHERE key = ?1 AND generation > ?2 AND generation <= ?3",
            params![key, archived, last],
        )?;
        tx.run(
            "UPDATE objects SET archived = ?2 WHERE key = ?1",
            params![key, last],
        )?;
        *used -= bytes + count * record_cost(key, 0);
        Ok(Ok(None))
    }

    fn snapshot_data(&self) -> Result<SnapshotData> {
        let db = lock(&self.db);
        for (key, record) in lock(&self.cache).records() {
            save(&db, key, record)?;
        }
        let mut objects =
            db.prepare_cached("SELECT key, manifest, archived FROM objects ORDER BY key")?;
        let mut pending = db.prepare_cached(
            "SELECT key, generation, payload FROM pending ORDER BY key, generation",
        )?;
        let objects = objects
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let pending = pending
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(SnapshotData {
            objects,
            pending,
            size: lock(&self.meta).size,
        })
    }
}

/// Statements that are parsed once per connection.
trait Prepared {
    fn run(&self, sql: &str, params: impl Params) -> rusqlite::Result<usize>;
    fn fetch<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T>;
}

impl Prepared for Connection {
    fn run(&self, sql: &str, params: impl Params) -> rusqlite::Result<usize> {
        self.prepare_cached(sql)?.execute(params)
    }

    fn fetch<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        self.prepare_cached(sql)?.query_row(params, read)
    }
}

fn record_cost(key: &str, bytes: usize) -> u64 {
    (key.len() + bytes + 32) as u64
}

/// Plan against a validated manifest.
fn plan(
    manifest: &Manifest,
    input: &AppendInput,
    limit: usize,
) -> Result<ReceiptPlan, AppendError> {
    let existing = manifest
        .entries
        .iter()
        .zip(1..)
        .find(|(entry, _)| entry.request_id == input.request_id)
        .map(|(entry, generation)| (generation, entry));
    plan_receipt(manifest.length, manifest.generation, existing, input, limit)
}

fn record(db: &Connection, cache: &mut Cache, key: &str) -> Result<Option<Arc<Record>>> {
    if let Some(record) = cache.get(key) {
        return Ok(Some(record.clone()));
    }
    let stored = db
        .fetch("SELECT manifest FROM objects WHERE key = ?1", [key], |r| {
            r.get(0)
        })
        .optional()?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let record = Arc::new(Record::decode(stored).context("decode committed manifest")?);
    remember(db, cache, key, record.clone())?;
    Ok(Some(record))
}

/// Cache a committed manifest, and store those that leave the cache for it.
fn remember(db: &Connection, cache: &mut Cache, key: &str, record: Arc<Record>) -> Result<()> {
    for (key, record) in cache.insert(key, record) {
        save(db, &key, &record)?;
    }
    Ok(())
}

fn save(db: &Connection, key: &str, record: &Record) -> Result<()> {
    if record.unsaved() {
        db.run(
            "UPDATE objects SET manifest = ?2 WHERE key = ?1",
            params![key, record.encoded()],
        )?;
    }
    Ok(())
}

/// The generation up to which the archive holds an existing object.
fn archived(db: &Connection, key: &str) -> rusqlite::Result<Option<u64>> {
    db.fetch("SELECT archived FROM objects WHERE key = ?1", [key], |r| {
        r.get(0)
    })
    .optional()
}

fn storage_error(error: impl std::fmt::Display) -> raft::Error {
    StorageError::Other(std::io::Error::other(error.to_string()).into()).into()
}

impl Storage for Store {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState::new(lock(&self.meta).hard.clone(), self.conf()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let meta = lock(&self.meta);
        if low <= meta.base {
            return Err(StorageError::Compacted.into());
        }
        let max = max_size.into().unwrap_or(u64::MAX);
        let mut total = 0;
        let mut entries = Vec::new();
        let first = meta.unapplied.front().map_or(u64::MAX, |entry| entry.index);
        if low >= first {
            let wanted = meta.unapplied.iter().skip((low - first) as usize);
            for entry in wanted.take_while(|entry| entry.index < high) {
                total += u64::from(entry.compute_size());
                if total > max && !entries.is_empty() {
                    break;
                }
                entries.push(entry.clone());
            }
            return Ok(entries);
        }
        let db = lock(&self.db);
        let mut query = db
            .prepare_cached("SELECT entry FROM log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx")
            .map_err(storage_error)?;
        let mut rows = query.query(params![low, high]).map_err(storage_error)?;
        while let Some(row) = rows.next().map_err(storage_error)? {
            let bytes: Vec<u8> = row.get(0).map_err(storage_error)?;
            total += bytes.len() as u64;
            if total > max && !entries.is_empty() {
                break;
            }
            entries.push(Entry::parse_from_bytes(&bytes).map_err(storage_error)?);
        }
        Ok(entries)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let meta = lock(&self.meta);
        if idx == meta.base {
            return Ok(meta.base_term);
        }
        if idx < meta.base {
            return Err(StorageError::Compacted.into());
        }
        if let Some(entry) = meta.unapplied.iter().find(|entry| entry.index == idx) {
            return Ok(entry.term);
        }
        lock(&self.db)
            .fetch("SELECT term FROM log WHERE idx = ?1", [idx], |r| r.get(0))
            .optional()
            .map_err(storage_error)?
            .ok_or(StorageError::Unavailable.into())
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(lock(&self.meta).base + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(lock(&self.meta).last)
    }

    fn snapshot(&self, request_index: u64, _: u64) -> raft::Result<Snapshot> {
        let index = self.applied();
        if index < request_index {
            return Err(StorageError::SnapshotTemporarilyUnavailable.into());
        }
        let term = self.term(index)?;
        let data = self.snapshot_data().map_err(storage_error)?;
        let mut snapshot = Snapshot::default();
        let metadata = snapshot.mut_metadata();
        metadata.index = index;
        metadata.term = term;
        metadata.set_conf_state(self.conf());
        snapshot.set_data(bincode::serialize(&data).map_err(storage_error)?.into());
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;
    use append_core::{plan_append, AppendPlan};
    use std::collections::BTreeMap;

    const ENTRIES: usize = 140;

    fn open(path: Option<&Path>, state: usize) -> Store {
        let limits = Limits {
            append: 1024,
            manifest: 1 << 20,
            entries: ENTRIES,
            state,
        };
        Store::open(path, vec![1], limits, "test").unwrap()
    }

    fn entries(store: &Store, commands: &[Command]) -> Vec<Entry> {
        let first = store.applied() + 1;
        let entries: Vec<_> = commands
            .iter()
            .zip(first..)
            .map(|(command, index)| Entry {
                index,
                term: 1,
                data: bincode::serialize(command).unwrap().into(),
                ..Entry::default()
            })
            .collect();
        store.persist(None, &entries, None).unwrap();
        entries
    }

    fn apply(store: &Store, command: Command) -> Applied {
        let entries = entries(store, &[command]);
        store.apply(entries).unwrap().pop().unwrap().2
    }

    fn append(key: &str, id: u64) -> Command {
        Command::Append {
            key: key.into(),
            request_id: id.to_string(),
            payload: Bytes::from(id.to_string()),
            expected_offset: None,
        }
    }

    /// Requests must see exactly what the database holds.
    fn check(store: &Store) -> BTreeMap<String, Manifest> {
        let data = store.snapshot_data().unwrap();
        let mut size = 0;
        for (key, _, payload) in &data.pending {
            size += record_cost(key, payload.len());
        }
        let mut manifests = BTreeMap::new();
        for (key, stored, archived) in data.objects {
            let record = store.record(&key).unwrap().unwrap();
            let manifest: Manifest = serde_json::from_slice(&stored).unwrap();
            assert_eq!(record.encoded(), stored);
            assert_eq!(record.manifest, manifest);
            assert_eq!(record.etag(), crate::manifest_etag(&manifest).unwrap());
            let state = store.local_state(&key).unwrap().unwrap();
            assert_eq!(state, (manifest.clone(), archived));
            size += record_cost(&key, stored.len());
            manifests.insert(key, manifest);
        }
        assert_eq!(data.size, size);
        manifests
    }

    #[test]
    fn cached_manifests_follow_every_command_and_restart() {
        // The second quota leaves no room to cache, and the third evicts.
        for (state, disk) in [
            (8 << 20, true),
            (6000, true),
            (200_000, true),
            (8 << 20, false),
            (30_000, false),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("shard.sqlite");
            let path = disk.then_some(path.as_path());
            let mut store = open(path, state);
            let mut model = BTreeMap::<String, Manifest>::new();
            let mut random = 7u64;
            for step in 0..600 {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = format!("log-{}", (random >> 33) % 5);
                let old = model.get(&key).cloned();
                let generation = old.as_ref().map_or(0, |old| old.generation);
                match (random >> 40) % 16 {
                    0 if disk => {
                        drop(store);
                        store = open(path, state);
                    }
                    0 => {
                        check(&store);
                        lock(&store.cache).clear();
                    }
                    1 => {
                        let etag = old.as_ref().map(|m| crate::manifest_etag(m).unwrap());
                        let retire = Command::Retire {
                            key: key.clone(),
                            etag,
                            require_archived: false,
                        };
                        if apply(&store, retire).is_ok() && step % 2 == 0 {
                            // Make the key usable again.
                            let marker = serde_json::to_vec(&Manifest::default()).unwrap();
                            store
                                .atomically(|| {
                                    let sql = "DELETE FROM objects WHERE key = ?1";
                                    lock(&store.db).execute(sql, [&key])?;
                                    lock(&store.meta).size -= record_cost(&key, marker.len());
                                    Ok(())
                                })
                                .unwrap();
                            lock(&store.cache).remove(&key);
                            model.remove(&key);
                        } else if check(&store).contains_key(&key) {
                            model.insert(key, Manifest::default());
                        }
                    }
                    2 => {
                        let _ = apply(
                            &store,
                            Command::ArchivedBatch {
                                key,
                                first: 1,
                                last: generation,
                            },
                        );
                    }
                    3 => {
                        let manifest = model.values().next().cloned().unwrap_or_default();
                        let import = Command::ImportArchive {
                            key: key.clone(),
                            manifest: manifest.clone(),
                        };
                        if apply(&store, import).is_ok() {
                            model.entry(key).or_insert(manifest);
                        }
                    }
                    // Some of these repeat an ID.
                    _ => {
                        let id = (random >> 44) % 200;
                        let reply = apply(&store, append(&key, id));
                        let input = AppendInput::from_bytes(
                            &key,
                            &id.to_string(),
                            id.to_string().as_bytes(),
                            None,
                        );
                        let planned =
                            plan_append(&old.clone().unwrap_or_default(), &input, ENTRIES);
                        match (reply, planned) {
                            (Ok(Some(reply)), Ok(AppendPlan::Existing(receipt))) => {
                                assert!(reply.replayed);
                                assert_eq!(reply.receipt, receipt);
                            }
                            (Ok(Some(reply)), Ok(AppendPlan::Commit { manifest, receipt })) => {
                                assert!(!reply.replayed);
                                assert_eq!(reply.receipt, receipt);
                                model.insert(key, manifest);
                            }
                            (Err(ProxyError::Retired), _) => assert_eq!(generation, 0),
                            (Err(ProxyError::Full), Ok(AppendPlan::Commit { .. })) => {}
                            // An imported copy names the segments of its source.
                            (Err(_), Err(_)) => {}
                            (reply, planned) => panic!("{reply:?} but planned {planned:?}"),
                        }
                    }
                }
                // A check also saves what only the cache holds.
                if disk || step % 16 == 0 {
                    assert_eq!(check(&store), model);
                }
                for (key, manifest) in &model {
                    assert_eq!(store.manifest(key).unwrap().as_ref(), Some(manifest));
                }
            }
        }
    }

    #[test]
    fn snapshot_install_and_rollback_leave_no_older_manifest() {
        let directory = tempfile::tempdir().unwrap();
        let leader = open(Some(&directory.path().join("leader.sqlite")), 8 << 20);
        let follower = open(None, 8 << 20);
        for id in 0..3 {
            for store in [&leader, &follower] {
                apply(store, append("log", id)).unwrap();
                apply(store, append("gone", id)).unwrap();
            }
        }
        check(&follower);
        let etag = leader.record("gone").unwrap().unwrap().etag().to_owned();
        apply(
            &leader,
            Command::Retire {
                key: "gone".into(),
                etag: Some(etag),
                require_archived: false,
            },
        )
        .unwrap();
        for id in 3..ENTRIES as u64 {
            apply(&leader, append("log", id)).unwrap();
        }
        let snapshot = leader.snapshot(0, 2).unwrap();
        follower.persist(Some(&snapshot), &[], None).unwrap();
        let installed = check(&follower);
        assert_eq!(installed, check(&leader));
        assert_eq!(installed["log"].generation, ENTRIES as u64);
        assert!(matches!(
            apply(&follower, append("gone", 9)),
            Err(ProxyError::Retired)
        ));

        // The first entry is applied, and the gap then rolls it back.
        apply(&leader, append("next", 0)).unwrap();
        let before = check(&leader);
        let mut gap = entries(&leader, &[append("next", 1), append("next", 2)]);
        gap[1].index += 1;
        assert!(leader.apply(gap).is_err());
        assert_eq!(check(&leader), before);
    }

    #[test]
    fn a_full_shard_in_memory_keeps_manifests_that_only_the_cache_holds() {
        let store = open(None, 200_000);
        for id in 0..3 {
            apply(&store, append("log", id)).unwrap();
        }
        let before = store.manifest("log").unwrap();
        for id in 0.. {
            let mut command = append(&format!("other-{id}"), id);
            if let Command::Append { payload, .. } = &mut command {
                *payload = vec![7; 1000].into();
            }
            if apply(&store, command).is_err() {
                break;
            }
            // Keep it in the cache, where it is newer than the database.
            store.record("log").unwrap();
        }
        for id in 3.. {
            match apply(&store, append("log", id)) {
                Ok(_) => assert!(id < 10),
                Err(error) => {
                    assert!(matches!(error, ProxyError::Full));
                    break;
                }
            }
        }
        let manifest = store.manifest("log").unwrap();
        assert!(manifest.as_ref().unwrap().generation >= before.unwrap().generation);
        assert_eq!(check(&store).get("log"), manifest.as_ref());
        assert!(matches!(
            apply(&store, append("log", 99)),
            Err(ProxyError::Full)
        ));
        assert_eq!(store.manifest("log").unwrap(), manifest);
    }

    #[test]
    fn a_held_manifest_does_not_change() {
        let store = open(None, 8 << 20);
        apply(&store, append("log", 0)).unwrap();
        let held = store.record("log").unwrap().unwrap();
        let copy = held.manifest.clone();
        apply(&store, append("log", 1)).unwrap();
        assert_eq!(held.manifest, copy);
        assert_eq!(held.etag(), crate::manifest_etag(&copy).unwrap());
        assert_eq!(check(&store)["log"].generation, 2);
    }
    #[test]
    fn a_round_syncs_at_most_once_and_a_failed_one_leaves_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("shard.sqlite");
        let store = open(Some(&path), 8 << 20);
        apply(&store, append("log", 0)).unwrap();
        let wal = || {
            let file = directory.path().join("shard.sqlite-wal");
            std::fs::metadata(file).unwrap().len()
        };
        let (size, before) = (wal(), check(&store));
        store.atomically(|| Ok(())).unwrap();
        assert_eq!(wal(), size, "a round without changes wrote to the disk");

        let failed: Result<()> = store.atomically(|| {
            let next = entries(&store, &[append("log", 1)]);
            store.apply(next)?;
            store.persist_commit(2)?;
            bail!("the round fails")
        });
        assert!(failed.is_err() && wal() == size);
        assert_eq!((store.applied(), check(&store)), (1, before.clone()));
        drop(store);
        let store = open(Some(&path), 8 << 20);
        assert_eq!((store.applied(), store.last_index().unwrap()), (1, 1));
        assert_eq!(check(&store), before);
    }
}
