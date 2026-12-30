//! Appends to one object that overlap in this process share root writes.
//!
//! Each append stores its payload while it reads the root. Whoever comes first then
//! publishes everything that is ready with one conditional write, and the others get
//! their receipts from it. This only saves requests: the conditional write still decides
//! alone what is committed, also between processes.
use crate::{
    backoff,
    snapshots::{Head, Root},
    AppendReply, AppendService, ProxyError, Write,
};
use append_core::AppendInput;
use bytes::Bytes;
use futures::FutureExt;
use std::{
    collections::HashMap,
    future::Future,
    pin::pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::{sync::oneshot, time::timeout};

/// Largest number of appends in one root write.
const BATCH: usize = 256;

type Reply = Result<AppendReply, ProxyError>;

struct Job {
    write: Write<'static>,
    /// Counts steps in the lane. A root read later than this shows what this append met.
    started: u64,
    reply: Mutex<Option<oneshot::Sender<Reply>>>,
}

/// The newest root known, and when it began to be true.
struct Known {
    head: Option<Head>,
    since: u64,
}

impl Known {
    fn root(&self) -> Root {
        let root = self.head.as_ref().map(|head| (*head.root).clone());
        root.unwrap_or_default()
    }

    fn age(&self) -> (u64, u64) {
        let head = self.head.as_ref();
        (head.map_or(0, |head| head.root.generation), self.since)
    }
}

#[derive(Default)]
struct Lane {
    clock: AtomicU64,
    /// When a root write last began or failed. A root read before must not decide any more:
    /// it is most likely old, and could refuse an append which that write still stores.
    tried: AtomicU64,
    queue: Mutex<Vec<Arc<Job>>>,
    turn: tokio::sync::Mutex<Option<Known>>,
}

impl Lane {
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    fn remove(&self, job: &Job) {
        let mut queue = self.queue.lock().unwrap();
        queue.retain(|other| !std::ptr::eq(&**other, job));
    }

    fn send(&self, job: &Job, reply: Reply) {
        self.remove(job);
        if let Some(sender) = job.reply.lock().unwrap().take() {
            let _ = sender.send(reply);
        }
    }

    fn send_all(&self, jobs: &[Arc<Job>], replies: Vec<Option<Reply>>) {
        for (job, reply) in jobs.iter().zip(replies) {
            self.send(job, reply.expect("every append was planned"));
        }
    }
}

#[derive(Default)]
pub(super) struct Lanes(Mutex<HashMap<String, (usize, Arc<Lane>)>>);

/// Keeps a lane while somebody uses it.
struct Member<'a> {
    lanes: &'a Lanes,
    key: &'a str,
    lane: Arc<Lane>,
}

impl Lanes {
    fn enter<'a>(&'a self, key: &'a str) -> Member<'a> {
        let mut lanes = self.0.lock().unwrap();
        let (members, lane) = lanes.entry(key.to_owned()).or_default();
        *members += 1;
        Member {
            lanes: self,
            key,
            lane: lane.clone(),
        }
    }
}

impl Member<'_> {
    fn alone(&self) -> bool {
        self.lanes.0.lock().unwrap()[self.key].0 == 1
    }
}

impl Drop for Member<'_> {
    fn drop(&mut self) {
        let mut lanes = self.lanes.0.lock().unwrap();
        if let Some((members, _)) = lanes.get_mut(self.key) {
            *members -= 1;
            if *members == 0 {
                lanes.remove(self.key);
            }
        }
    }
}

/// Takes an append out of the queue when its request ends.
struct Queued<'a>(&'a Lane, Arc<Job>);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

/// Run both until the first is done. Returns the result of the second if it is too.
pub(super) async fn overlap<A, B>(
    first: impl Future<Output = A>,
    second: &mut (impl Future<Output = B> + Unpin),
) -> (A, Option<B>) {
    let (mut first, mut done) = (pin!(first), None);
    loop {
        tokio::select! {
            biased;
            result = &mut first => return (result, done),
            result = &mut *second, if done.is_none() => done = Some(result),
        }
    }
}

impl AppendService {
    /// Store a payload, unless the object is known to have grown past its offset. Then it
    /// is most likely refused, and what it stored would remain as garbage.
    fn hurry(&self, key: &str, expected: Option<u64>) -> bool {
        let seen = expected.and_then(|offset| Some((offset, self.seen.get(key)?)));
        seen.is_none_or(|(offset, root)| root.length <= offset)
    }

    pub(super) async fn enqueue(&self, key: &str, input: AppendInput, payload: Bytes) -> Reply {
        let result = timeout(self.config.append_timeout, async {
            let member = self.lanes.enter(key);
            let mut attempt = 0;
            let result = self.join(&member, input.clone(), payload, &mut attempt);
            if let Some(reply) = result.await {
                return reply;
            }
            // A last CAS may have committed despite a lost response. Only
            // resolve existing receipts here, never issue another write.
            if let Ok(Some(head)) = self.load(key).await {
                let writes = [Write::new(input)];
                let segment = &writes[0].input.segment;
                let mut root = Arc::unwrap_or_clone(head.root);
                if let Ok(reply) = root.plan(self, &writes, segment).await {
                    if reply.replayed {
                        return Ok(reply);
                    }
                }
            }
            Err(ProxyError::Unavailable)
        });
        result.await.map_err(|_| ProxyError::Unavailable)?
    }

    /// Returns nothing if all attempts have failed.
    async fn join(
        &self,
        member: &Member<'_>,
        input: AppendInput,
        payload: Bytes,
        attempt: &mut usize,
    ) -> Option<Reply> {
        let (key, lane) = (member.key, &*member.lane);
        let started = lane.tick();
        let segment = input.segment.clone();
        let hurry = self.hurry(key, input.expected_offset);
        let write = Write::new(input);
        let mut own;
        loop {
            let since = lane.tick();
            let mut upload = pin!(self.put_immutable(&segment, payload.clone()).fuse());
            let (head, mut stored) = match hurry {
                true => overlap(self.load(key), &mut upload).await,
                false => (self.load(key).await, None),
            };
            match head {
                Ok(head) => own = Some(Known { head, since }),
                Err(ProxyError::Backend) => own = None,
                Err(error) => return Some(Err(error)),
            }
            if let Some(known) = &own {
                // Whatever this root decides needs no turn.
                let mut root = known.root();
                let length = root.length;
                match root
                    .plan(self, std::slice::from_ref(&write), &segment)
                    .await
                {
                    Ok(reply) if reply.replayed => return Some(Ok(reply)),
                    Ok(_) => {}
                    Err(ProxyError::Backend) => own = None,
                    // It may follow one that is being committed.
                    Err(ProxyError::Conflict(_))
                        if !member.alone()
                            && write.input.expected_offset.is_some_and(|at| at > length) => {}
                    Err(error) => return Some(Err(error)),
                }
            }
            if stored.is_none() {
                stored = Some(upload.await);
            }
            match stored.expect("the upload has ended") {
                Ok(()) => break,
                Err(ProxyError::Backend) => {}
                Err(error) => return Some(Err(error)),
            }
            if self.failed(attempt).await {
                return None;
            }
        }

        let (reply, mut result) = oneshot::channel();
        let job = Arc::new(Job {
            write,
            started,
            reply: Mutex::new(Some(reply)),
        });
        let _queued = Queued(lane, job.clone());
        lane.queue.lock().unwrap().push(job);
        loop {
            let mut turn = tokio::select! {
                biased;
                reply = &mut result => return reply.ok(),
                turn = lane.turn.lock() => turn,
            };
            let mut known = turn.take();
            let tried = lane.tried.load(Ordering::Relaxed);
            if let Some(own) = own.take().filter(|own| own.since > tried) {
                known = match known {
                    Some(known) if known.age() > own.age() => Some(known),
                    _ => Some(own),
                };
            }
            let mut done = true;
            // The first batch can be too early for this append, or full.
            while done && result.is_empty() {
                (known, done) = match self.lead(key, lane, known).await {
                    Ok(known) => (Some(known), true),
                    Err(_) => {
                        lane.tried.store(lane.tick(), Ordering::Relaxed);
                        (None, false)
                    }
                };
            }
            *turn = known;
            drop(turn);
            if !done && result.is_empty() && self.failed(attempt).await {
                return None;
            }
        }
    }

    /// Returns whether to give up.
    async fn failed(&self, attempt: &mut usize) -> bool {
        *attempt += 1;
        if *attempt < self.config.max_attempts {
            backoff(*attempt - 1).await;
        }
        *attempt >= self.config.max_attempts
    }

    /// Decide about the appends that wait, with one conditional write. An error leaves
    /// open what was committed.
    async fn lead(
        &self,
        key: &str,
        lane: &Lane,
        known: Option<Known>,
    ) -> Result<Known, ProxyError> {
        let jobs: Vec<_> = {
            let queue = lane.queue.lock().unwrap();
            queue.iter().take(BATCH).cloned().collect()
        };
        let result = self.decide(key, lane, known, &jobs).await;
        if let Err(error) = &result {
            if !matches!(error, ProxyError::Backend) {
                // The object is retired or broken for all of them.
                jobs.iter()
                    .for_each(|job| lane.send(job, Err(error.clone())));
            }
        }
        result
    }

    async fn decide(
        &self,
        key: &str,
        lane: &Lane,
        known: Option<Known>,
        mut jobs: &[Arc<Job>],
    ) -> Result<Known, ProxyError> {
        let mut known = match known {
            Some(known) => known,
            None => self.look(key, lane).await?,
        };
        loop {
            let mut root = known.root();
            let (before, length) = (root.generation, root.length);
            let mut replies: Vec<Option<Reply>> = vec![None; jobs.len()];
            // An append with an offset may only be on its way to a root that ends there. A
            // later root with another length then proves that it was not stored. So it cannot
            // follow another one of the same batch.
            let place = |job: &Job| match job.write.input.expected_offset {
                Some(at) if at == length => 1,
                Some(_) => 0,
                None => 2,
            };
            for turn in 0..3 {
                for (job, reply) in jobs.iter().zip(&mut replies) {
                    if place(job) != turn {
                        continue;
                    }
                    let write = std::slice::from_ref(&job.write);
                    let segment = &job.write.input.segment;
                    match root.plan(self, write, segment).await {
                        Err(ProxyError::Backend) => return Err(ProxyError::Backend),
                        result => *reply = Some(result),
                    }
                }
            }
            let fresh = jobs.iter().all(|job| job.started < known.since);
            if root.generation == before {
                // Nothing to write. Refuse only by a root that is new enough.
                if fresh {
                    lane.send_all(jobs, replies);
                    return Ok(known);
                }
                known = self.look(key, lane).await?;
                continue;
            }
            let prepared = match root.prepare(self) {
                Err(ProxyError::Full) if jobs.len() > 1 => {
                    jobs = &jobs[..jobs.len() / 2];
                    continue;
                }
                Err(ProxyError::Full) if !fresh => {
                    known = self.look(key, lane).await?;
                    continue;
                }
                Err(ProxyError::Full) => {
                    lane.send(&jobs[0], Err(ProxyError::Full));
                    return Ok(known);
                }
                prepared => prepared?,
            };
            self.put_metadata(&prepared.objects).await?;
            let since = lane.tick();
            // This request can end before the write does.
            lane.tried.store(since, Ordering::Relaxed);
            let head = self.put_root(key, known.head.as_ref(), prepared).await?;
            // Now everything holds that was decided from the new root. An append whose offset
            // comes later may follow one that still waits.
            let length = head.root.length;
            let offset = |job: &Job| job.write.input.expected_offset;
            let first = {
                let queue = lane.queue.lock().unwrap();
                let offsets = queue.iter().filter_map(|job| offset(job));
                offsets.filter(|&at| at >= length).min()
            };
            for (job, reply) in jobs.iter().zip(replies) {
                let follows = offset(job)
                    .is_some_and(|at| at == length || first.is_some_and(|first| first < at));
                if !matches!(reply, Some(Err(_))) || !follows {
                    lane.send(job, reply.expect("every append was planned"));
                }
            }
            let head = Some(head);
            return Ok(Known { head, since });
        }
    }

    async fn look(&self, key: &str, lane: &Lane) -> Result<Known, ProxyError> {
        let since = lane.tick();
        let head = self.load(key).await?;
        Ok(Known { head, since })
    }
}
