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
use rusqlite::{params, Connection, OptionalExtension, Params, Row, Transaction};
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, path::Path, rc::Rc, sync::Arc};

#[derive(Clone)]
pub(super) struct Store {
    db: Rc<RefCell<Connection>>,
    cache: Rc<RefCell<Cache>>,
    voters: Vec<u64>,
    limits: Limits,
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
            db: Rc::new(RefCell::new(db)),
            cache: Rc::new(RefCell::new(Cache::new(limits.state))),
            voters,
            limits,
        })
    }

    fn conf(&self) -> ConfState {
        ConfState::from((self.voters.clone(), Vec::new()))
    }

    pub(super) fn applied(&self) -> Result<u64> {
        Ok(self
            .db
            .borrow()
            .fetch("SELECT applied FROM meta", [], |row| row.get(0))?)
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
        let mut db = self.db.borrow_mut();
        let tx = db.transaction()?;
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
            self.cache.borrow_mut().clear();
            tx.execute_batch("DELETE FROM log; DELETE FROM pending; DELETE FROM objects;")?;
            {
                let mut objects = tx.prepare_cached("INSERT INTO objects VALUES (?1, ?2, ?3)")?;
                for (key, manifest, archived) in data.objects {
                    objects.execute(params![key, manifest, archived])?;
                }
                let mut pending = tx.prepare_cached("INSERT INTO pending VALUES (?1, ?2, ?3)")?;
                for (key, generation, payload) in data.pending {
                    pending.execute(params![key, generation, payload])?;
                }
            }
            tx.run(
                "UPDATE meta SET applied = ?1, base = ?1, base_term = ?2, size = ?3",
                params![meta.index, meta.term, data.size],
            )?;
        }
        if let Some(first) = entries.first() {
            tx.run("DELETE FROM log WHERE idx >= ?1", [first.index])?;
            let mut insert = tx.prepare_cached("INSERT INTO log VALUES (?1, ?2, ?3)")?;
            for entry in entries {
                insert.execute(params![entry.index, entry.term, entry.write_to_bytes()?])?;
            }
        }
        if let Some(hard) = hard {
            tx.run("UPDATE meta SET hard = ?1", [hard.write_to_bytes()?])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(super) fn persist_commit(&self, commit: u64) -> Result<()> {
        let mut hard = self.initial_state()?.hard_state;
        hard.commit = commit;
        self.persist(None, &[], Some(&hard))
    }

    pub(super) fn apply(&self, entries: Vec<Entry>) -> Result<Vec<(u64, u64, Applied)>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let mut cache = self.cache.borrow_mut();
        let result = self.apply_entries(&mut cache, entries);
        if result.is_err() {
            // The transaction was rolled back.
            cache.clear();
        }
        result
    }

    fn apply_entries(
        &self,
        cache: &mut Cache,
        entries: Vec<Entry>,
    ) -> Result<Vec<(u64, u64, Applied)>> {
        let mut db = self.db.borrow_mut();
        let tx = db.transaction()?;
        let mut applied: u64 = tx.fetch("SELECT applied FROM meta", [], |row| row.get(0))?;
        let mut replies = Vec::new();
        for entry in entries {
            ensure!(
                entry.index == applied + 1,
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
                    self.apply_command(&tx, cache, command)?,
                ));
            }
            applied = entry.index;
        }
        tx.run("UPDATE meta SET applied = ?1", [applied])?;
        let base: u64 = tx.fetch("SELECT base FROM meta", [], |row| row.get(0))?;
        if applied >= base + LOG_TAIL * 2 {
            let keep_from = applied - LOG_TAIL;
            let term: u64 =
                tx.fetch("SELECT term FROM log WHERE idx = ?1", [keep_from], |row| {
                    row.get(0)
                })?;
            tx.run("DELETE FROM log WHERE idx <= ?1", [keep_from])?;
            tx.run(
                "UPDATE meta SET base = ?1, base_term = ?2",
                params![keep_from, term],
            )?;
        }
        tx.commit()?;
        Ok(replies)
    }

    fn apply_command(
        &self,
        tx: &Transaction<'_>,
        cache: &mut Cache,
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
                next.push(LogEntry::from_commit(&input, &receipt), &receipt)?;
                let encoded = next.encoded();
                let size: u64 = tx.fetch("SELECT size FROM meta", [], |row| row.get(0))?;
                let extra_object = if new_object { record_cost(&key, 0) } else { 0 };
                let next_size = size - old_size as u64
                    + encoded.len() as u64
                    + record_cost(&key, payload.len())
                    + extra_object;
                if encoded.len() > self.limits.manifest || next_size > self.limits.state as u64 {
                    return Ok(Err(ProxyError::Full));
                }
                tx.run(
                    "INSERT INTO objects VALUES (?1, ?2, 0) ON CONFLICT(key) DO UPDATE SET manifest=excluded.manifest",
                    params![key, encoded],
                )?;
                tx.run(
                    "INSERT INTO pending VALUES (?1, ?2, ?3)",
                    params![key, receipt.generation, payload.as_ref()],
                )?;
                tx.run("UPDATE meta SET size = ?1", [next_size])?;
                cache.insert(&key, Arc::new(next));
                Ok(Ok(Some(AppendReply {
                    receipt,
                    replayed: false,
                })))
            }
            Command::Archived { key, generation } => {
                Self::confirm_archive(tx, &key, generation, generation)
            }
            Command::ArchivedBatch { key, first, last } => {
                Self::confirm_archive(tx, &key, first, last)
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
                    let size: u64 = tx.fetch("SELECT size FROM meta", [], |r| r.get(0))?;
                    if size + cost > self.limits.state as u64 {
                        return Ok(Err(ProxyError::Full));
                    }
                    tx.run(
                        "INSERT INTO objects VALUES (?1, ?2, 0)",
                        params![key, marker],
                    )?;
                    tx.run("UPDATE meta SET size = size + ?1", [cost])?;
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
                tx.run("UPDATE meta SET size = size - ?1", [freed])?;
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
                let size: u64 = tx.fetch("SELECT size FROM meta", [], |row| row.get(0))?;
                if encoded.len() > self.limits.manifest || size + cost > self.limits.state as u64 {
                    return Ok(Err(ProxyError::Full));
                }
                tx.run(
                    "INSERT INTO objects VALUES (?1, ?2, ?3)",
                    params![key, encoded, manifest.generation],
                )?;
                tx.run("UPDATE meta SET size = size + ?1", [cost])?;
                Ok(Ok(None))
            }
        }
    }

    pub(super) fn contains(&self, key: &str) -> Result<bool> {
        Ok(self.db.borrow().fetch(
            "SELECT EXISTS(SELECT 1 FROM objects WHERE key = ?1)",
            [key],
            |row| row.get(0),
        )?)
    }

    pub(super) fn record(&self, key: &str) -> Result<Option<Arc<Record>>> {
        record(&self.db.borrow(), &mut self.cache.borrow_mut(), key)
    }

    pub(super) fn manifest(&self, key: &str) -> Result<Option<Manifest>> {
        Ok(self.record(key)?.map(|record| record.manifest.clone()))
    }

    pub(super) fn local_state(&self, key: &str) -> Result<Option<(Manifest, u64)>> {
        Ok(self.manifest(key)?.zip(archived(&self.db.borrow(), key)?))
    }

    pub(super) fn pending(&self, key: &str, generation: u64) -> Result<Option<Bytes>> {
        let db = self.db.borrow();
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
        let db = self.db.borrow();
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
        let record = record(&db, &mut self.cache.borrow_mut(), &key)?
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

    fn confirm_archive(tx: &Transaction<'_>, key: &str, first: u64, last: u64) -> Result<Applied> {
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
        tx.run(
            "UPDATE meta SET size = size - ?1",
            [bytes + count * record_cost(key, 0)],
        )?;
        Ok(Ok(None))
    }

    fn snapshot_data(db: &Connection) -> Result<SnapshotData> {
        let size = db.fetch("SELECT size FROM meta", [], |row| row.get(0))?;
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
            size,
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
    cache.insert(key, record.clone());
    Ok(Some(record))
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
        let bytes: Vec<u8> = self
            .db
            .borrow()
            .fetch("SELECT hard FROM meta", [], |r| r.get(0))
            .map_err(storage_error)?;
        let hard = HardState::parse_from_bytes(&bytes).map_err(storage_error)?;
        Ok(RaftState::new(hard, self.conf()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.first_index()? {
            return Err(StorageError::Compacted.into());
        }
        let db = self.db.borrow();
        let mut query = db
            .prepare_cached("SELECT entry FROM log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx")
            .map_err(storage_error)?;
        let mut rows = query.query(params![low, high]).map_err(storage_error)?;
        let mut total = 0;
        let mut entries = Vec::new();
        let max = max_size.into().unwrap_or(u64::MAX);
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
        let db = self.db.borrow();
        let (base, base_term): (u64, u64) = db
            .fetch("SELECT base, base_term FROM meta", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(storage_error)?;
        if idx == base {
            return Ok(base_term);
        }
        if idx < base {
            return Err(StorageError::Compacted.into());
        }
        db.fetch("SELECT term FROM log WHERE idx = ?1", [idx], |r| r.get(0))
            .optional()
            .map_err(storage_error)?
            .ok_or(StorageError::Unavailable.into())
    }

    fn first_index(&self) -> raft::Result<u64> {
        let base: u64 = self
            .db
            .borrow()
            .fetch("SELECT base FROM meta", [], |r| r.get(0))
            .map_err(storage_error)?;
        Ok(base + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        self.db
            .borrow()
            .fetch(
                "SELECT COALESCE((SELECT max(idx) FROM log), base) FROM meta",
                [],
                |r| r.get(0),
            )
            .map_err(storage_error)
    }

    fn snapshot(&self, request_index: u64, _: u64) -> raft::Result<Snapshot> {
        let index = self.applied().map_err(storage_error)?;
        if index < request_index {
            return Err(StorageError::SnapshotTemporarilyUnavailable.into());
        }
        let term = self.term(index)?;
        let data = Self::snapshot_data(&self.db.borrow()).map_err(storage_error)?;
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
    use append_core::{plan_append, AppendPlan};
    use std::collections::BTreeMap;

    fn open(path: Option<&Path>, state: usize) -> Store {
        let limits = Limits {
            append: 1024,
            manifest: 1 << 20,
            entries: 40,
            state,
        };
        Store::open(path, vec![1], limits, "test").unwrap()
    }

    fn entries(store: &Store, commands: &[Command]) -> Vec<Entry> {
        let first = store.applied().unwrap() + 1;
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
        let data = Store::snapshot_data(&store.db.borrow()).unwrap();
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
        for state in [8 << 20, 6000, 200_000] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("shard.sqlite");
            let mut store = open(Some(&path), state);
            let mut model = BTreeMap::<String, Manifest>::new();
            let mut random = 7u64;
            for step in 0..600 {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = format!("log-{}", (random >> 33) % 5);
                let old = model.get(&key).cloned();
                let generation = old.as_ref().map_or(0, |old| old.generation);
                match (random >> 40) % 16 {
                    0 => {
                        drop(store);
                        store = open(Some(&path), state);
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
                            let db = store.db.borrow();
                            db.execute("DELETE FROM objects WHERE key = ?1", [&key])
                                .unwrap();
                            db.run(
                                "UPDATE meta SET size = size - ?1",
                                [record_cost(
                                    &key,
                                    serde_json::to_vec(&Manifest::default()).unwrap().len(),
                                )],
                            )
                            .unwrap();
                            store.cache.borrow_mut().remove(&key);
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
                        let planned = plan_append(&old.clone().unwrap_or_default(), &input, 40);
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
                assert_eq!(check(&store), model);
            }
        }
    }

    #[test]
    fn snapshot_install_and_rollback_leave_no_older_manifest() {
        let leader = open(None, 8 << 20);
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
        for id in 3..40 {
            apply(&leader, append("log", id)).unwrap();
        }
        let snapshot = leader.snapshot(0, 2).unwrap();
        follower.persist(Some(&snapshot), &[], None).unwrap();
        let installed = check(&follower);
        assert_eq!(installed, check(&leader));
        assert_eq!(installed["log"].generation, 40);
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
}
