//! Seeded client operations. Waves overlap internally and run in order.
use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Line {
    pub id: String,
    pub body: String,
    pub offset: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Range {
    Full,
    Closed { start: usize, end: usize },
    From { start: usize },
    Suffix { count: usize },
}

impl Range {
    pub fn header(&self) -> Option<String> {
        match self {
            Self::Full => None,
            Self::Closed { start, end } => Some(format!("bytes={start}-{end}")),
            Self::From { start } => Some(format!("bytes={start}-")),
            Self::Suffix { count } => Some(format!("bytes=-{count}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum Request {
    Append { key: String, line: Line },
    Batch { key: String, lines: Vec<Line> },
    Get { key: String, range: Range },
    Head { key: String },
}

impl Request {
    pub fn key(&self) -> &str {
        match self {
            Self::Append { key, .. }
            | Self::Batch { key, .. }
            | Self::Get { key, .. }
            | Self::Head { key } => key,
        }
    }
    pub fn lines(&self) -> &[Line] {
        match self {
            Self::Append { line, .. } => std::slice::from_ref(line),
            Self::Batch { lines, .. } => lines,
            _ => &[],
        }
    }
}

/// How an operation picks its request once it is invoked.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Plan {
    Fixed(Request),
    /// Expect the highest length any earlier reply acknowledged for the key.
    AtTail(Request),
    /// Send the exact request of an earlier operation again.
    Retry(usize),
}

#[derive(Clone, Debug, Serialize)]
pub struct Job {
    pub plan: Plan,
    /// The cold process is only used for the closing audit.
    pub process: usize,
}

/// The storage requests that faults and crashes interrupt in one run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Aim {
    Any,
    Reads,
    Commits,
    Maintenance,
}

pub const COLD: usize = 2;

pub struct Workload {
    pub jobs: Vec<Job>,
    pub waves: Vec<Vec<usize>>,
    pub retain: usize,
    pub inline_bytes: usize,
    pub faults: usize,
    pub crashes: usize,
    pub aim: Aim,
}

impl Workload {
    pub fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        // Cover fault families evenly for any contiguous range of seeds.
        let (faults, crashes) = [(0, 0), (4, 0), (0, 2), (3, 1)][(seed % 4) as usize];
        let retain = if (seed / 4).is_multiple_of(2) { 0 } else { 2 };
        // Zero writes every block before its root. Tiny tails freeze at once, so
        // their payloads leave the root as soon as a background copy is durable.
        let inline_bytes = [0, 1, 100, 700][(seed / 8 % 4) as usize];
        let aim = [Aim::Any, Aim::Commits, Aim::Maintenance, Aim::Reads][(seed / 32 % 4) as usize];
        let (a, b) = ("logs/a", "logs/b");
        let first = random.body(3, 3);
        let base = first.len() as u64;
        let line = |id: &str, body: String, offset| Line {
            id: id.into(),
            body,
            offset,
        };
        let append = |key: &str, id: &str, body: String, offset| Request::Append {
            key: key.into(),
            line: line(id, body, offset),
        };
        let get = |key: &str, range| {
            Plan::Fixed(Request::Get {
                key: key.into(),
                range,
            })
        };
        let head = |key: &str| Plan::Fixed(Request::Head { key: key.into() });
        // Bounded retention requires every append to state its offset.
        let blind = |offset| if retain == 0 { None } else { Some(offset) };
        let mut w = Self {
            jobs: vec![],
            waves: vec![],
            retain,
            inline_bytes,
            faults,
            crashes,
            aim,
        };

        let other = random.body(2, 4);
        w.wave(
            &mut random,
            vec![
                Plan::Fixed(append(a, "base", first, Some(0))),
                Plan::Fixed(append(b, "base", other, blind(0))),
            ],
        );

        w.wave(&mut random, vec![Plan::Retry(0), Plan::Retry(1)]);

        let racer = random.body(2, 5);
        let (x, y) = (random.body(1, 4), random.body(1, 4));
        let end = base + x.len() as u64;
        let mut changed = racer.clone();
        changed.replace_range(..1, "!");
        let batch = Request::Batch {
            key: a.into(),
            lines: vec![line("x", x, Some(base)), line("y", y, blind(end))],
        };
        let more = append(b, "more", random.body(1, 5), None);
        w.wave(
            &mut random,
            vec![
                Plan::Fixed(append(a, "racer", racer, Some(base))),
                Plan::Fixed(append(a, "racer", changed, Some(base))),
                Plan::Fixed(batch),
                Plan::AtTail(more),
                get(a, Range::Full),
                get(b, Range::Closed { start: 1, end: 9 }),
            ],
        );

        // Exact retries resolve whatever the previous wave left uncertain.
        let fill = append(a, "fill", random.body(2, 5), None);
        let suffix = (random.next() % 6 + 1) as usize;
        w.wave(
            &mut random,
            vec![
                Plan::Retry(4),
                Plan::Retry(6),
                Plan::Retry(7),
                Plan::AtTail(fill),
                get(a, Range::Suffix { count: suffix }),
            ],
        );

        // A bad second offset must reject the whole batch.
        let torn = Request::Batch {
            key: b.into(),
            lines: vec![
                line("torn", random.body(1, 3), blind(0)),
                line("tail", random.body(1, 3), Some(9_999)),
            ],
        };
        let last = append(b, "last", random.body(1, 5), None);
        w.wave(
            &mut random,
            vec![
                Plan::AtTail(torn),
                Plan::AtTail(last),
                Plan::Retry(0),
                get(a, Range::From { start: 2 }),
                head(b),
            ],
        );

        // A process without local state observes every key after the bucket
        // settles. It then has to resolve receipts from storage alone.
        w.wave(
            &mut random,
            vec![
                get(a, Range::Full),
                get(b, Range::Full),
                head(a),
                get(b, Range::From { start: 9_999 }),
                Plan::Retry(0),
                Plan::Retry(13),
                Plan::Retry(16),
            ],
        );
        for &id in w.waves.last().unwrap() {
            w.jobs[id].process = COLD;
        }
        w
    }

    fn wave(&mut self, random: &mut Random, plans: Vec<Plan>) {
        let mut ids = vec![];
        for plan in plans {
            ids.push(self.jobs.len());
            self.jobs.push(Job {
                plan,
                process: (random.next() % 2) as usize,
            });
        }
        self.waves.push(ids);
    }
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }
    fn body(&mut self, minimum: usize, spread: u64) -> String {
        (0..minimum + (self.next() % spread) as usize)
            .map(|_| char::from(b'a' + (self.next() % 26) as u8))
            .collect()
    }
}
