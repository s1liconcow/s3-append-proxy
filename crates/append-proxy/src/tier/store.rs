use super::{Applied, Command, DrainRecord, Limits};
use crate::{core_error, AppendReply, ProxyError};
use anyhow::{ensure, Context, Result};
use append_core::{plan_append, AppendInput, AppendPlan, Manifest};
use bytes::Bytes;
use protobuf::Message as _;
use raft::prelude::{ConfState, Entry, EntryType, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, path::Path, rc::Rc};

#[derive(Clone)]
pub(super) struct Store {
    db: Rc<RefCell<Connection>>,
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
            .query_row("SELECT applied FROM meta", [], |row| row.get(0))?)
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
            tx.execute_batch("DELETE FROM log; DELETE FROM pending; DELETE FROM objects;")?;
            {
                let mut objects = tx.prepare("INSERT INTO objects VALUES (?1, ?2, ?3)")?;
                for (key, manifest, archived) in data.objects {
                    objects.execute(params![key, manifest, archived])?;
                }
                let mut pending = tx.prepare("INSERT INTO pending VALUES (?1, ?2, ?3)")?;
                for (key, generation, payload) in data.pending {
                    pending.execute(params![key, generation, payload])?;
                }
            }
            tx.execute(
                "UPDATE meta SET applied = ?1, base = ?1, base_term = ?2, size = ?3",
                params![meta.index, meta.term, data.size],
            )?;
        }
        if let Some(first) = entries.first() {
            tx.execute("DELETE FROM log WHERE idx >= ?1", [first.index])?;
            let mut insert = tx.prepare("INSERT INTO log VALUES (?1, ?2, ?3)")?;
            for entry in entries {
                insert.execute(params![entry.index, entry.term, entry.write_to_bytes()?])?;
            }
        }
        if let Some(hard) = hard {
            tx.execute("UPDATE meta SET hard = ?1", [hard.write_to_bytes()?])?;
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
        let mut db = self.db.borrow_mut();
        let tx = db.transaction()?;
        let mut applied: u64 = tx.query_row("SELECT applied FROM meta", [], |row| row.get(0))?;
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
                replies.push((entry.index, entry.term, self.apply_command(&tx, command)?));
            }
            applied = entry.index;
        }
        tx.execute("UPDATE meta SET applied = ?1", [applied])?;
        let base: u64 = tx.query_row("SELECT base FROM meta", [], |row| row.get(0))?;
        if applied >= base + LOG_TAIL * 2 {
            let keep_from = applied - LOG_TAIL;
            let term: u64 =
                tx.query_row("SELECT term FROM log WHERE idx = ?1", [keep_from], |row| {
                    row.get(0)
                })?;
            tx.execute("DELETE FROM log WHERE idx <= ?1", [keep_from])?;
            tx.execute(
                "UPDATE meta SET base = ?1, base_term = ?2",
                params![keep_from, term],
            )?;
        }
        tx.commit()?;
        Ok(replies)
    }

    fn apply_command(&self, tx: &Transaction<'_>, command: Command) -> Result<Applied> {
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
                let old = object(tx, &key)?;
                let manifest: Manifest = old
                    .as_ref()
                    .map(|value| serde_json::from_slice(&value.0))
                    .transpose()?
                    .unwrap_or_default();
                if old.is_some() && manifest.generation == 0 {
                    return Ok(Err(ProxyError::Retired));
                }
                let input = AppendInput::from_bytes(&key, &request_id, &payload, expected_offset);
                let (manifest, receipt) = match plan_append(&manifest, &input, self.limits.entries)
                {
                    Ok(AppendPlan::Existing(receipt)) => {
                        return Ok(Ok(Some(AppendReply {
                            receipt,
                            replayed: true,
                        })))
                    }
                    Ok(AppendPlan::Commit { manifest, receipt }) => (manifest, receipt),
                    Err(error) => return Ok(Err(core_error(error))),
                };
                let encoded = serde_json::to_vec(&manifest)?;
                let size: u64 = tx.query_row("SELECT size FROM meta", [], |row| row.get(0))?;
                let extra_object = if old.is_none() {
                    record_cost(&key, 0)
                } else {
                    0
                };
                let next_size = size - old.as_ref().map_or(0, |value| value.0.len() as u64)
                    + encoded.len() as u64
                    + record_cost(&key, payload.len())
                    + extra_object;
                if encoded.len() > self.limits.manifest || next_size > self.limits.state as u64 {
                    return Ok(Err(ProxyError::Full));
                }
                tx.execute(
                    "INSERT INTO objects VALUES (?1, ?2, 0) ON CONFLICT(key) DO UPDATE SET manifest=excluded.manifest",
                    params![key, encoded],
                )?;
                tx.execute(
                    "INSERT INTO pending VALUES (?1, ?2, ?3)",
                    params![key, receipt.generation, payload.as_ref()],
                )?;
                tx.execute("UPDATE meta SET size = ?1", [next_size])?;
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
                let Some((bytes, archived)) = object(tx, &key)? else {
                    if etag.is_some() {
                        return Ok(Err(ProxyError::Precondition));
                    }
                    let cost = record_cost(&key, marker.len());
                    let size: u64 = tx.query_row("SELECT size FROM meta", [], |r| r.get(0))?;
                    if size + cost > self.limits.state as u64 {
                        return Ok(Err(ProxyError::Full));
                    }
                    tx.execute(
                        "INSERT INTO objects VALUES (?1, ?2, 0)",
                        params![key, marker],
                    )?;
                    tx.execute("UPDATE meta SET size = size + ?1", [cost])?;
                    return Ok(Ok(None));
                };
                let manifest: Manifest = serde_json::from_slice(&bytes)?;
                if manifest.generation == 0 {
                    return Ok(Ok(None));
                }
                if Some(crate::manifest_etag(&manifest)?) != etag {
                    return Ok(Err(ProxyError::Precondition));
                }
                if require_archived && archived != manifest.generation {
                    return Ok(Err(ProxyError::Unavailable));
                }
                let (count, pending): (u64, u64) = tx.query_row(
                    "SELECT count(*), coalesce(sum(length(payload)), 0) FROM pending WHERE key = ?1",
                    [&key], |r| Ok((r.get(0)?, r.get(1)?)))?;
                let freed = bytes.len() as u64 + pending + count * record_cost(&key, 0)
                    - marker.len() as u64;
                tx.execute("DELETE FROM pending WHERE key = ?1", [&key])?;
                tx.execute(
                    "UPDATE objects SET manifest = ?2, archived = 0 WHERE key = ?1",
                    params![key, marker],
                )?;
                tx.execute("UPDATE meta SET size = size - ?1", [freed])?;
                Ok(Ok(None))
            }
            Command::ImportArchive { key, manifest } => {
                // Concurrent first accesses may both fetch S3. Only the first
                // import can initialize the key; later imports preserve local work.
                if object(tx, &key)?.is_some() {
                    return Ok(Ok(None));
                }
                manifest.validate()?;
                let encoded = serde_json::to_vec(&manifest)?;
                let cost = record_cost(&key, encoded.len());
                let size: u64 = tx.query_row("SELECT size FROM meta", [], |row| row.get(0))?;
                if encoded.len() > self.limits.manifest || size + cost > self.limits.state as u64 {
                    return Ok(Err(ProxyError::Full));
                }
                tx.execute(
                    "INSERT INTO objects VALUES (?1, ?2, ?3)",
                    params![key, encoded, manifest.generation],
                )?;
                tx.execute("UPDATE meta SET size = size + ?1", [cost])?;
                Ok(Ok(None))
            }
        }
    }

    pub(super) fn contains(&self, key: &str) -> Result<bool> {
        Ok(self.db.borrow().query_row(
            "SELECT EXISTS(SELECT 1 FROM objects WHERE key = ?1)",
            [key],
            |row| row.get(0),
        )?)
    }

    pub(super) fn manifest(&self, key: &str) -> Result<Option<Manifest>> {
        Ok(self.local_state(key)?.map(|(manifest, _)| manifest))
    }

    pub(super) fn local_state(&self, key: &str) -> Result<Option<(Manifest, u64)>> {
        object(&self.db.borrow(), key)?
            .map(|(bytes, archived)| {
                Ok((
                    serde_json::from_slice(&bytes).context("decode committed manifest")?,
                    archived,
                ))
            })
            .transpose()
    }

    pub(super) fn pending(&self, key: &str, generation: u64) -> Result<Option<Bytes>> {
        let db = self.db.borrow();
        Ok(db
            .query_row(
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
            .query_row(
                "SELECT o.key, o.manifest, o.archived
             FROM pending p JOIN objects o ON o.key = p.key AND p.generation = o.archived + 1
             WHERE p.key > ?1 ORDER BY p.key LIMIT 1",
                [after],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((key, manifest, archived)) = row else {
            return Ok(None);
        };
        let manifest: Manifest = serde_json::from_slice(&manifest)?;
        let mut query = db.prepare(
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
        let Some((_, archived)) = object(tx, key)? else {
            return Ok(Err(ProxyError::Corrupt));
        };
        if last <= archived {
            return Ok(Ok(None));
        }
        if first == 0 || first > last || first > archived + 1 {
            return Ok(Err(ProxyError::Corrupt));
        }
        let (count, bytes): (u64, u64) = tx.query_row(
            "SELECT count(*), coalesce(sum(length(payload)), 0) FROM pending
             WHERE key = ?1 AND generation > ?2 AND generation <= ?3",
            params![key, archived, last],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if count != last - archived {
            return Ok(Err(ProxyError::Corrupt));
        }
        tx.execute(
            "DELETE FROM pending WHERE key = ?1 AND generation > ?2 AND generation <= ?3",
            params![key, archived, last],
        )?;
        tx.execute(
            "UPDATE objects SET archived = ?2 WHERE key = ?1",
            params![key, last],
        )?;
        tx.execute(
            "UPDATE meta SET size = size - ?1",
            [bytes + count * record_cost(key, 0)],
        )?;
        Ok(Ok(None))
    }

    fn snapshot_data(db: &Connection) -> Result<SnapshotData> {
        let size = db.query_row("SELECT size FROM meta", [], |row| row.get(0))?;
        let mut objects = db.prepare("SELECT key, manifest, archived FROM objects ORDER BY key")?;
        let mut pending =
            db.prepare("SELECT key, generation, payload FROM pending ORDER BY key, generation")?;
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

fn record_cost(key: &str, bytes: usize) -> u64 {
    (key.len() + bytes + 32) as u64
}

fn object(db: &Connection, key: &str) -> rusqlite::Result<Option<(Vec<u8>, u64)>> {
    db.query_row(
        "SELECT manifest, archived FROM objects WHERE key = ?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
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
            .query_row("SELECT hard FROM meta", [], |r| r.get(0))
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
            .prepare("SELECT entry FROM log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx")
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
            .query_row("SELECT base, base_term FROM meta", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(storage_error)?;
        if idx == base {
            return Ok(base_term);
        }
        if idx < base {
            return Err(StorageError::Compacted.into());
        }
        db.query_row("SELECT term FROM log WHERE idx = ?1", [idx], |r| r.get(0))
            .optional()
            .map_err(storage_error)?
            .ok_or(StorageError::Unavailable.into())
    }

    fn first_index(&self) -> raft::Result<u64> {
        let base: u64 = self
            .db
            .borrow()
            .query_row("SELECT base FROM meta", [], |r| r.get(0))
            .map_err(storage_error)?;
        Ok(base + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        self.db
            .borrow()
            .query_row(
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
