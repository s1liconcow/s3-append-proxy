//! SQLite transactions on a shared append store.
//!
//! SQLite queries the store's B+ tree through `shared_btree`. Tree edits and
//! SQLite page changes publish together in one conditional append.

mod sql;
mod table;

use crate::{append::AppendClient, store::Store};

pub use crate::{btree::Entry, store::Error};
pub use rusqlite::{
    params, params_from_iter, types::Value, version as sqlite_version, Error as SqlError,
    ErrorCode as SqlErrorCode, Params,
};
pub(crate) use sql::import_legacy_index;
pub use sql::{BTree, QueryResult, StatementResult, Transaction};

/// A handle to the same named store used by `AppendClient::btree`.
pub struct Database {
    store: Store,
}

impl AppendClient {
    /// Open a handle at this append endpoint. The first transaction loads the
    /// store, and the first commit creates it if absent.
    pub fn database(&self, name: &str) -> Result<Database, Error> {
        Ok(Database {
            store: Store::new(self, name)?,
        })
    }
}

impl Database {
    /// Refresh the shared snapshot and start a local transaction.
    pub async fn begin(&mut self) -> Result<Transaction<'_>, Error> {
        let edits = self.store.begin().await?;
        Transaction::begin(self, edits)
    }

    /// Resolve a pending commit with the exact original append intent.
    pub async fn retry_commit(&mut self) -> Result<bool, Error> {
        self.store.retry_commit().await
    }
}
