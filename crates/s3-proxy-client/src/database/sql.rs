use bytes::Bytes;
use rusqlite::{
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    types::{Value, ValueRef},
    Connection, Params, Statement, MAIN_DB,
};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{table, Database, Entry, Error};
use crate::{
    btree::{index::Index, Edits},
    store::pages::{MAX_IMAGE_PAGES, PAGE_BYTES},
};

const BTREE_TABLE: &str = "shared_btree";

/// A private SQLite snapshot. Drop it to discard changes or commit it to
/// publish both SQL and B-tree changes atomically.
pub struct Transaction<'db> {
    database: &'db mut Database,
    connection: Connection,
    edits: Arc<Mutex<Edits>>,
    initial_image: Option<Vec<u8>>,
}

#[derive(Debug, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// Rows or a change count from a single SQL statement, with SQLite's last
/// inserted row ID for this connection.
pub struct StatementResult {
    pub rows: Option<QueryResult>,
    pub changed: Option<usize>,
    pub last_insert_rowid: i64,
}

impl<'db> Transaction<'db> {
    pub(super) fn begin(database: &'db mut Database, edits: Edits) -> Result<Self, Error> {
        let image = database.store.image();
        let connection = open_image(image)?;
        let edits = Arc::new(Mutex::new(edits));
        table::register(&connection, edits.clone())?;
        if database.store.has_legacy_table() {
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, false)?;
            connection.execute_batch("DROP TABLE main.shared_btree")?;
        }
        connection
            .execute_batch("CREATE VIRTUAL TABLE IF NOT EXISTS shared_btree USING append_btree")?;
        let initial_image = if image.is_empty() || database.store.has_legacy_table() {
            Some(connection.serialize(MAIN_DB)?.to_vec())
        } else {
            None
        };
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
        connection.pragma_update(None, "max_page_count", MAX_IMAGE_PAGES as i64)?;
        connection.execute_batch("BEGIN")?;
        connection.authorizer(Some(authorize));
        Ok(Self {
            database,
            connection,
            edits,
            initial_image,
        })
    }

    /// Execute a single statement and return the number of rows changed.
    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize, Error> {
        ensure_active(&self.connection)?;
        Ok(self.connection.execute(sql, params)?)
    }

    /// Execute a single statement and collect its columns and rows, including
    /// results from a write with a RETURNING clause.
    pub fn query(&self, sql: &str, params: impl Params) -> Result<QueryResult, Error> {
        ensure_active(&self.connection)?;
        let statement = self.connection.prepare(sql)?;
        if statement.column_count() == 0 {
            return Err(rusqlite::Error::InvalidQuery.into());
        }
        collect_rows(statement, params)
    }

    /// Run a statement whose result shape is unknown until it is prepared.
    pub fn run(&self, sql: &str, params: impl Params) -> Result<StatementResult, Error> {
        ensure_active(&self.connection)?;
        let mut statement = self.connection.prepare(sql)?;
        let (rows, changed) = if statement.column_count() == 0 {
            (None, Some(statement.execute(params)?))
        } else {
            (Some(collect_rows(statement, params)?), None)
        };
        Ok(StatementResult {
            rows,
            changed,
            last_insert_rowid: self.connection.last_insert_rowid(),
        })
    }

    /// Access the shared B+ tree within this transaction.
    pub fn btree(&self) -> BTree<'_> {
        BTree {
            connection: &self.connection,
            edits: &self.edits,
        }
    }

    /// Publish this transaction in one append. A conflict requires a fresh
    /// transaction. For an unknown outcome, call `Database::retry_commit`.
    pub async fn commit(self) -> Result<(), Error> {
        let Self {
            database,
            connection,
            edits,
            initial_image,
        } = self;
        ensure_active(&connection)?;
        connection.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        connection.execute_batch("COMMIT")?;
        let edits = std::mem::take(&mut *edits.lock().map_err(|_| Error::Aborted)?);
        {
            let image = connection.serialize(MAIN_DB)?;
            let updated_image = (initial_image.as_deref() != Some(&*image)).then_some(&*image);
            database.store.prepare_commit(edits, updated_image)?;
        }
        drop(connection);
        database.retry_commit().await?;
        Ok(())
    }
}

fn collect_rows(mut statement: Statement<'_>, params: impl Params) -> Result<QueryResult, Error> {
    let columns: Vec<_> = statement
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    let rows = statement.query_map(params, |row| {
        (0..columns.len())
            .map(|index| match row.get_ref(index)? {
                ValueRef::Text(_) => row.get(index).map(Value::Text),
                value => Ok(value.into()),
            })
            .collect()
    })?;
    Ok(QueryResult {
        rows: rows.collect::<Result<_, _>>()?,
        columns,
    })
}

/// The B+ tree as seen by the current SQL transaction.
pub struct BTree<'tx> {
    connection: &'tx Connection,
    edits: &'tx Mutex<Edits>,
}

impl BTree<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.edits()?.get(key))
    }

    /// Insert a key or replace its value.
    pub fn insert(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.edits()?.insert(key, value);
        Ok(())
    }

    /// Return whether the key was removed.
    pub fn remove(&self, key: &[u8]) -> Result<bool, Error> {
        Ok(self.edits()?.remove(key))
    }

    /// Return up to `limit` entries in byte order, starting at the inclusive
    /// lower bound and stopping before the exclusive upper bound.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<Entry>, Error> {
        Ok(self.edits()?.scan(start, end, limit))
    }

    fn edits(&self) -> Result<MutexGuard<'_, Edits>, Error> {
        ensure_active(self.connection)?;
        self.edits.lock().map_err(|_| Error::Aborted)
    }
}

fn open_image(image: &[u8]) -> Result<Connection, Error> {
    let mut connection = Connection::open_in_memory()?;
    if image.is_empty() {
        connection.pragma_update(None, "page_size", PAGE_BYTES as i64)?;
    } else {
        connection.deserialize_read_exact(MAIN_DB, image, image.len(), false)?;
    }
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)?;
    Ok(connection)
}

pub(crate) fn import_legacy_index(image: &[u8]) -> Result<Index, Error> {
    let connection = open_image(image)?;
    let mut statement = connection.prepare("SELECT key, value FROM main.shared_btree")?;
    let mut rows = statement.query([])?;
    let mut index = Index::default();
    while let Some(row) = rows.next()? {
        let key: Vec<u8> = row.get(0)?;
        let value: Vec<u8> = row.get(1)?;
        index.insert(Bytes::from(key), Bytes::from(value));
    }
    Ok(index)
}

fn ensure_active(connection: &Connection) -> Result<(), Error> {
    if connection.is_autocommit() {
        return Err(Error::Aborted);
    }
    Ok(())
}

fn authorize(context: AuthContext<'_>) -> Authorization {
    match context.action {
        AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
        | AuthAction::Pragma { .. }
        | AuthAction::Transaction { .. }
        | AuthAction::Savepoint { .. }
        | AuthAction::CreateTempIndex { .. }
        | AuthAction::CreateTempTable { .. }
        | AuthAction::CreateTempTrigger { .. }
        | AuthAction::CreateTempView { .. }
        | AuthAction::CreateVtable { .. }
        | AuthAction::DropVtable { .. } => Authorization::Deny,
        AuthAction::AlterTable { table_name, .. }
        | AuthAction::CreateTable { table_name }
        | AuthAction::DropTable { table_name }
        | AuthAction::CreateIndex { table_name, .. }
        | AuthAction::CreateTrigger { table_name, .. }
            if table_name.eq_ignore_ascii_case(BTREE_TABLE) =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }
}
