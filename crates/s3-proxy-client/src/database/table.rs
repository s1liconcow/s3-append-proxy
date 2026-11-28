use rusqlite::{
    types::ValueRef,
    vtab::{
        read_only_module, sqlite3_vtab, sqlite3_vtab_cursor, Context, CreateVTab, Filters,
        IndexFlags, IndexInfo, VTab, VTabConfig, VTabConnection, VTabCursor, VTabKind,
    },
    Connection, Error, Result,
};
use std::{
    ops::Bound,
    sync::{Arc, Mutex},
};

use crate::btree::{index::Record, Edits};

pub(super) fn register(connection: &Connection, edits: Arc<Mutex<Edits>>) -> Result<()> {
    connection.create_module(c"append_btree", read_only_module::<Table>(), Some(edits))
}

const EXACT: i32 = 1;
const AT_LEAST: i32 = 2;
const AFTER: i32 = 4;
const AT_MOST: i32 = 8;
const BEFORE: i32 = 16;

#[repr(C)]
struct Table {
    base: sqlite3_vtab,
    edits: Arc<Mutex<Edits>>,
}

// SQLite uses the leading sqlite3_vtab field and rusqlite owns the allocation.
unsafe impl<'table> VTab<'table> for Table {
    type Aux = Arc<Mutex<Edits>>;
    type Cursor = Cursor;

    fn connect(
        connection: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _args: &[&[u8]],
    ) -> Result<(String, Self)> {
        connection.config(VTabConfig::Innocuous)?;
        Ok((
            "CREATE TABLE x(key BLOB PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID".into(),
            Self {
                base: sqlite3_vtab::default(),
                edits: aux.cloned().ok_or(Error::InvalidQuery)?,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        use rusqlite::vtab::IndexConstraintOp::*;

        let mut exact = None;
        let mut start = None;
        let mut end = None;
        for (index, constraint) in info.constraints().enumerate() {
            if constraint.column() != 0 || !constraint.is_usable() {
                continue;
            }
            match constraint.operator() {
                SQLITE_INDEX_CONSTRAINT_EQ => {
                    exact = Some(index);
                    break;
                }
                SQLITE_INDEX_CONSTRAINT_GE => start = Some((index, AT_LEAST)),
                SQLITE_INDEX_CONSTRAINT_GT => start = Some((index, AFTER)),
                SQLITE_INDEX_CONSTRAINT_LE => end = Some((index, AT_MOST)),
                SQLITE_INDEX_CONSTRAINT_LT => end = Some((index, BEFORE)),
                _ => {}
            }
        }
        if let Some(index) = exact {
            info.constraint_usage(index).set_argv_index(1);
            info.set_idx_num(EXACT);
            info.set_idx_cstr(c"key = ?");
            info.set_estimated_cost(1.0);
            info.set_estimated_rows(1);
            info.set_idx_flags(IndexFlags::SQLITE_INDEX_SCAN_UNIQUE);
            return Ok(());
        }
        let mut flags = 0;
        for (position, (index, flag)) in start.into_iter().chain(end).enumerate() {
            info.constraint_usage(index)
                .set_argv_index(position as i32 + 1);
            flags |= flag;
        }
        info.set_idx_num(flags);
        if flags != 0 {
            info.set_idx_cstr(c"key range");
            info.set_estimated_cost(100.0);
        }
        Ok(())
    }

    fn open(&'table mut self) -> Result<Self::Cursor> {
        Ok(Cursor {
            base: sqlite3_vtab_cursor::default(),
            edits: self.edits.clone(),
            records: Vec::new(),
            position: 0,
        })
    }
}

impl CreateVTab<'_> for Table {
    const KIND: VTabKind = VTabKind::Default;
}

#[repr(C)]
struct Cursor {
    base: sqlite3_vtab_cursor,
    edits: Arc<Mutex<Edits>>,
    records: Vec<Record>,
    position: usize,
}

// SQLite uses the leading sqlite3_vtab_cursor field.
unsafe impl VTabCursor for Cursor {
    fn filter(&mut self, flags: i32, _plan: Option<&str>, args: &Filters<'_>) -> Result<()> {
        let edits = self.edits.lock().map_err(|_| Error::InvalidQuery)?;
        let mut args = args.iter();
        self.position = 0;
        self.records = if flags == EXACT {
            match args.next() {
                Some(ValueRef::Blob(key)) => edits.index.get(key).cloned().into_iter().collect(),
                _ => Vec::new(),
            }
        } else {
            let start = bound(flags, AT_LEAST, AFTER, &mut args);
            let end = bound(flags, AT_MOST, BEFORE, &mut args);
            edits.index.scan(start, end, usize::MAX)
        };
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.position += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.position >= self.records.len()
    }

    fn column(&self, context: &mut Context, column: i32) -> Result<()> {
        let record = &self.records[self.position];
        let value = match column {
            0 => record.key.as_ref(),
            1 => record.value.as_ref(),
            _ => return Err(Error::InvalidColumnIndex(column as usize)),
        };
        context.set_result(&value)
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.position as i64 + 1)
    }
}

fn bound<'a>(
    flags: i32,
    inclusive: i32,
    exclusive: i32,
    args: &mut impl Iterator<Item = ValueRef<'a>>,
) -> Bound<&'a [u8]> {
    if flags & (inclusive | exclusive) != 0 {
        // SQLite still evaluates the predicate, including its type ordering.
        if let Some(ValueRef::Blob(key)) = args.next() {
            return if flags & inclusive != 0 {
                Bound::Included(key)
            } else {
                Bound::Excluded(key)
            };
        }
    }
    Bound::Unbounded
}
