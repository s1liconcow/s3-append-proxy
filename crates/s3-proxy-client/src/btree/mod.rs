//! A shared byte-keyed B+ tree backed by the append service.
//!
//! Clients opening the same name share an ordered index and refresh it at the
//! start of each transaction. The tree is also available to the optional SQL
//! layer.

pub(crate) mod index;

use bytes::Bytes;
use std::{collections::BTreeMap, ops::Bound};

use crate::{append::AppendClient, store::Store};
use index::{Index, Record};

pub use crate::store::Error;

/// A client-side handle to a named B+ tree.
pub struct BTree {
    store: Store,
}

/// A stable snapshot with local changes. Drop it to discard those changes.
pub struct Transaction<'tree> {
    store: &'tree mut Store,
    edits: Edits,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl AppendClient {
    /// Open a name on this append endpoint. The first commit creates the tree.
    pub fn btree(&self, name: &str) -> Result<BTree, Error> {
        Ok(BTree {
            store: Store::new(self, name)?,
        })
    }
}

impl BTree {
    pub async fn begin(&mut self) -> Result<Transaction<'_>, Error> {
        let edits = self.store.begin().await?;
        Ok(Transaction {
            store: &mut self.store,
            edits,
        })
    }

    /// Resolve a pending commit with the exact original append intent.
    pub async fn retry_commit(&mut self) -> Result<bool, Error> {
        self.store.retry_commit().await
    }
}

impl Transaction<'_> {
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.edits.get(key)
    }

    /// Insert a key or replace its value.
    pub fn insert(&mut self, key: &[u8], value: &[u8]) {
        self.edits.insert(key, value);
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        self.edits.remove(key)
    }

    /// Read in byte order from an inclusive start to an exclusive end.
    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>, limit: u32) -> Vec<Entry> {
        self.edits.scan(start, end, limit)
    }

    /// Append the changes atomically. Resolve a lost reply with
    /// `BTree::retry_commit` and start a fresh transaction after a conflict.
    pub async fn commit(self) -> Result<(), Error> {
        self.store.prepare_commit(self.edits, None)?;
        self.store.retry_commit().await?;
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Edits {
    pub index: Index,
    pub changes: BTreeMap<Bytes, Option<Bytes>>,
}

impl Edits {
    pub fn new(index: Index) -> Self {
        Self {
            index,
            changes: BTreeMap::new(),
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.index.get(key).map(|record| record.value.to_vec())
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) {
        if self
            .index
            .get(key)
            .is_some_and(|record| record.value == value)
        {
            return;
        }
        let key = Bytes::copy_from_slice(key);
        let value = Bytes::copy_from_slice(value);
        self.index.insert(key.clone(), value.clone());
        self.changes.insert(key, Some(value));
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        if !self.index.remove(key) {
            return false;
        }
        self.changes.insert(Bytes::copy_from_slice(key), None);
        true
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>, limit: u32) -> Vec<Entry> {
        self.index
            .scan(
                start.map_or(Bound::Unbounded, Bound::Included),
                end.map_or(Bound::Unbounded, Bound::Excluded),
                limit as usize,
            )
            .into_iter()
            .map(|Record { key, value }| Entry {
                key: key.to_vec(),
                value: value.to_vec(),
            })
            .collect()
    }
}
