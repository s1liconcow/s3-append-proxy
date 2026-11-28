//! Reference data and observations, independent of the B+ tree, SQLite and log format.
use serde::Serialize;
use std::collections::BTreeMap;

pub const WRITERS: usize = 4;
pub const ROUNDS: u8 = 2;
pub const SHARED: u8 = 32;
pub const RANGE_START: u8 = 24;
pub const RANGE_END: u8 = 42;
pub const LIMIT: usize = 12;

#[derive(Clone, Copy)]
pub struct Job {
    pub token: u8,
    pub sql: bool,
}

impl Job {
    pub fn new(round: u8, writer: usize) -> Self {
        Self {
            token: 1 + round * WRITERS as u8 + writer as u8,
            sql: writer >= 2,
        }
    }
}

#[derive(Clone, Serialize)]
pub struct Catalog {
    items: BTreeMap<u8, u8>,
    counter: i64,
    pub generation: u64,
}

impl Catalog {
    pub fn initial() -> Self {
        Self {
            items: (0..64).map(|key| (key, key)).collect(),
            counter: 0,
            generation: 1,
        }
    }

    pub fn publish(&mut self, job: Job) {
        self.items.remove(&job.token);
        self.items.insert(SHARED, job.token);
        self.items.insert(128 + job.token, job.token);
        if job.sql {
            self.counter += i64::from(job.token);
        }
        self.generation += 1;
    }

    pub fn view(&self, sql: bool) -> View {
        View {
            items: self.items.iter().map(|(&k, &v)| (k, v)).collect(),
            range: self
                .items
                .range(RANGE_START..RANGE_END)
                .take(LIMIT)
                .map(|(&k, &v)| (k, v))
                .collect(),
            point: self.items.get(&SHARED).copied(),
            joined: sql.then(|| (self.counter, self.items[&SHARED])),
        }
    }
}

#[derive(Debug, PartialEq, Serialize)]
pub struct View {
    pub items: Vec<(u8, u8)>,
    pub range: Vec<(u8, u8)>,
    pub point: Option<u8>,
    pub joined: Option<(i64, u8)>,
}
