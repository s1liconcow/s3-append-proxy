use serde::Serialize;

pub const CAPACITY: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Intent {
    pub key: String,
    pub id: String,
    pub body: String,
    pub offset: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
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

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "method", rename_all = "UPPERCASE")]
pub enum Request {
    Post(Intent),
    Get { key: String, range: Range },
    Head { key: String },
}

impl Request {
    pub fn key(&self) -> &str {
        match self {
            Self::Post(intent) => &intent.key,
            Self::Get { key, .. } | Self::Head { key } => key,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    None,
    Before,
    During,
    LoseReply,
    Deadline,
    CancelDuring,
    CancelAfter,
    CancelReader,
    Explore,
}

#[derive(Clone, Debug, Serialize)]
pub struct Job {
    pub request: Request,
    pub fault: Fault,
    pub instance: usize,
}

pub struct Workload {
    pub jobs: Vec<Job>,
    pub waves: Vec<Vec<u64>>,
    pub deadline: bool,
    pub contention: bool,
}

impl Workload {
    pub fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        let fault = [
            Fault::None,
            Fault::Before,
            Fault::During,
            Fault::LoseReply,
            Fault::Deadline,
            Fault::CancelDuring,
            Fault::CancelAfter,
            Fault::Explore,
        ][(seed % 8) as usize];
        let contention = matches!(fault, Fault::None | Fault::Explore);
        let key = format!("logs/{}", random.next() % 7);
        let other = format!("{key}-other");
        let first = Intent {
            key: key.clone(),
            id: "base".into(),
            body: random.body(3, 3),
            offset: Some(0),
        };
        let racer = Intent {
            key: key.clone(),
            id: "shared".into(),
            body: random.body(2, 5),
            offset: Some(first.body.len() as u64),
        };
        let get = |range| Request::Get {
            key: key.clone(),
            range,
        };
        let head = || Request::Head { key: key.clone() };
        let append = |id: &str, body: String, offset| {
            Request::Post(Intent {
                key: key.clone(),
                id: id.into(),
                body,
                offset,
            })
        };
        let clean = |request| (request, Fault::None);
        let mut workload = Self {
            jobs: Vec::new(),
            waves: Vec::new(),
            deadline: fault == Fault::Deadline,
            contention,
        };

        let secondary = if contention && random.next().is_multiple_of(2) {
            Request::Post(Intent {
                key: other.clone(),
                id: "base".into(),
                body: random.body(1, 6),
                offset: None,
            })
        } else {
            Request::Head { key: other.clone() }
        };
        workload.wave(
            &mut random,
            vec![clean(Request::Post(first.clone())), clean(secondary)],
        );
        workload.wave(
            &mut random,
            vec![(
                Request::Post(racer.clone()),
                if contention { Fault::None } else { fault },
            )]
            .into_iter()
            .chain([
                clean(get(Range::Full)),
                clean(get(Range::Closed { start: 1, end: 7 })),
                (get(Range::Full), Fault::CancelReader),
            ])
            .chain(if contention {
                let mut different_body = racer.clone();
                different_body.body.replace_range(..1, "!");
                let mut different_offset = racer.clone();
                different_offset.offset = None;
                vec![
                    clean(Request::Post(racer.clone())),
                    (Request::Post(different_body), fault),
                    clean(Request::Post(different_offset)),
                ]
            } else {
                Vec::new()
            })
            .collect(),
        );

        if contention {
            let fill = append("fill", random.body(2, 5), None);
            let spill = append("spill", random.body(1, 6), None);
            workload.wave(&mut random, vec![clean(fill), clean(spill)]);
            let noisy = if fault == Fault::Explore {
                Fault::Explore
            } else {
                Fault::None
            };
            let suffix = (random.next() % 6 + 1) as usize;
            let stale = append("stale", random.body(1, 4), Some(0));
            workload.wave(
                &mut random,
                vec![
                    clean(Request::Post(first)),
                    clean(stale),
                    (get(Range::Suffix { count: suffix }), noisy),
                ],
            );
        } else {
            workload.wave(
                &mut random,
                vec![
                    clean(Request::Post(racer)),
                    clean(get(Range::From { start: 2 })),
                ],
            );
        }

        // Every touched key gets a subsequent, unfaulted observation through
        // the same public router, including keys expected to be absent.
        workload.wave(
            &mut random,
            vec![
                clean(get(Range::Full)),
                clean(head()),
                clean(get(Range::Closed { start: 1, end: 7 })),
                clean(get(Range::From { start: 99 })),
                clean(Request::Get {
                    key: other,
                    range: Range::Full,
                }),
            ],
        );
        workload
    }

    fn wave(&mut self, random: &mut Random, requests: Vec<(Request, Fault)>) {
        let mut ids = Vec::new();
        for (request, fault) in requests {
            let id = self.jobs.len() as u64;
            ids.push(id);
            self.jobs.push(Job {
                request,
                fault,
                instance: (random.next().wrapping_add(id) % 2) as usize,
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
