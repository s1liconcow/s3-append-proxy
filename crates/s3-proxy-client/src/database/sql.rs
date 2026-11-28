use rusqlite::{
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
    types::{Value, ValueRef},
    Connection, OptionalExtension, Params, MAIN_DB,
};

use super::{
    pages::{MAX_IMAGE_PAGES, PAGE_BYTES},
    Database, Error,
};

const BTREE_TABLE: &str = "shared_btree";

/// A private SQLite snapshot. Drop it to discard changes or commit it to
/// publish both SQL and B-tree changes atomically.
pub struct Transaction<'db> {
    database: &'db mut Database,
    connection: Connection,
    initial_image: Option<Vec<u8>>,
}

#[derive(Debug, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl<'db> Transaction<'db> {
    pub(super) fn begin(database: &'db mut Database) -> Result<Self, Error> {
        let mut connection = Connection::open_in_memory()?;
        let image = &database.snapshot.image;
        let initial_image = if image.is_empty() {
            connection.pragma_update(None, "page_size", PAGE_BYTES as i64)?;
            connection.execute_batch(
                "CREATE TABLE shared_btree (key BLOB PRIMARY KEY, value BLOB NOT NULL)
                 STRICT, WITHOUT ROWID",
            )?;
            Some(connection.serialize(MAIN_DB)?.to_vec())
        } else {
            connection.deserialize_read_exact(MAIN_DB, image.as_slice(), image.len(), false)?;
            None
        };
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
        connection.pragma_update(None, "max_page_count", MAX_IMAGE_PAGES as i64)?;
        connection.execute_batch("BEGIN")?;
        connection.authorizer(Some(authorize));
        Ok(Self {
            database,
            connection,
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
        let mut statement = self.connection.prepare(sql)?;
        let columns: Vec<_> = statement
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if columns.is_empty() {
            return Err(rusqlite::Error::InvalidQuery.into());
        }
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

    /// Access the ordered key-value table within this transaction.
    pub fn btree(&self) -> BTree<'_> {
        BTree {
            connection: &self.connection,
        }
    }

    /// Publish this transaction in one append. A conflict requires a fresh
    /// transaction. For an unknown outcome, call `Database::retry_commit`.
    pub async fn commit(self) -> Result<(), Error> {
        let Self {
            database,
            connection,
            initial_image,
        } = self;
        ensure_active(&connection)?;
        connection.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        connection.execute_batch("COMMIT")?;
        {
            let image = connection.serialize(MAIN_DB)?;
            if initial_image.as_deref() != Some(&*image) {
                database.prepare_commit(&image)?;
            }
        }
        drop(connection);
        database.retry_commit().await?;
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Byte-keyed B-tree stored in the SQL table `shared_btree`.
pub struct BTree<'tx> {
    connection: &'tx Connection,
}

impl BTree<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        ensure_active(self.connection)?;
        Ok(self
            .connection
            .query_row(
                "SELECT value FROM main.shared_btree WHERE key = ?1",
                [key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Insert a key or replace its value.
    pub fn insert(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        ensure_active(self.connection)?;
        self.connection.execute(
            "INSERT INTO main.shared_btree (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    /// Return whether the key was removed.
    pub fn remove(&self, key: &[u8]) -> Result<bool, Error> {
        ensure_active(self.connection)?;
        Ok(self
            .connection
            .execute("DELETE FROM main.shared_btree WHERE key = ?1", [key])?
            != 0)
    }

    /// Return up to `limit` entries in byte order, starting at the inclusive
    /// lower bound and stopping before the exclusive upper bound.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<Entry>, Error> {
        ensure_active(self.connection)?;
        let predicate = match (start, end) {
            (Some(_), Some(_)) => "WHERE key >= ?1 AND key < ?2",
            (Some(_), None) => "WHERE key >= ?1",
            (None, Some(_)) => "WHERE key < ?2",
            (None, None) => "",
        };
        let mut statement = self.connection.prepare(&format!(
            "SELECT key, value FROM main.shared_btree {predicate} ORDER BY key LIMIT ?3"
        ))?;
        let rows = statement.query_map(params![start, end, limit], |row| {
            Ok(Entry {
                key: row.get(0)?,
                value: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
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
