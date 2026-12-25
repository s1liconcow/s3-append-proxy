//! Read grants: permission to read a replica for a moment without a probe.
//!
//! Strict freshness needs a probe of the journal before every read, unless
//! nobody else can have changed the volume. A busy gateway that has seen no
//! other writer for a while records a grant in the catalog. From then on, a
//! read may use the replica as it is if a probe or a commit confirmed it less
//! than the grant's term ago.
//!
//! A gateway may change the volume only while no other gateway holds a grant.
//! It first commits a revocation. The holder finds that when it next probes,
//! stops relying on the grant and deletes it. The other gateway waits for that,
//! but no longer than the term, since a holder that hung or died until then has
//! to probe again before its next read. Every read therefore still returns all
//! changes that committed before it began. A holder gives up its grant once it
//! is idle, so that nobody has to wait for it.
//!
//! The holder's own commits need no revocation. But another gateway can read
//! such a commit before its reply arrives here, so reads of what it changes
//! wait for the reply. If none arrives, the grant is unusable until the journal
//! has moved past the position where that commit could still land.

use crate::{
    catalog::{Blob, Catalog, Edits},
    lend,
    model::{decode, encode, grant_key, grants, invisible, key_id, revokes, Grant},
    ops::Terms,
};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// Give up a grant that spared no probe for this long.
const IDLE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
pub struct GrantOptions {
    /// How long one confirmation lasts. Zero turns grants off. A gateway
    /// respects the grants of others in any case.
    pub term: Duration,
    /// Ask for a grant after this many probes within a second,
    pub probes: u32,
    /// if no other gateway changed the volume for this long.
    pub quiet: Duration,
}

impl Default for GrantOptions {
    fn default() -> Self {
        Self {
            term: Duration::from_millis(25),
            probes: 32,
            quiet: Duration::from_secs(5),
        }
    }
}

/// A time on a clock that also runs while the machine is suspended.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub(crate) struct Time(Duration);

impl Time {
    pub fn now() -> Self {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        #[cfg(not(target_os = "macos"))]
        let clock = libc::CLOCK_BOOTTIME;
        #[cfg(target_os = "macos")]
        let clock = libc::CLOCK_MONOTONIC_RAW;
        // SAFETY: the pointer is valid, and the system always has this clock.
        let result = unsafe { libc::clock_gettime(clock, &mut time) };
        assert_eq!(result, 0, "the boot clock is missing");
        Self(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
    }

    pub fn elapsed(self) -> Duration {
        Self::now().0.saturating_sub(self.0)
    }
}

/// This gateway's view of its own grant and those of others.
pub(crate) struct Grants {
    options: GrantOptions,
    /// When another gateway last changed the volume, as far as is known here.
    foreign: Mutex<Option<Instant>>,
    /// The start of the current second of probes, and their number.
    busy: Mutex<(Instant, u32)>,
    /// When this gateway first saw each foreign grant revoked.
    revoked: Mutex<HashMap<(u64, u64), Time>>,
    /// Odd while an append to the journal has an unknown outcome.
    commits: watch::Sender<u64>,
    /// The inodes that the current append, or else the last one, changes.
    touched: Mutex<Touched>,
    /// The last use of the grant.
    used: Mutex<Time>,
    /// Where an append was given up that may still land.
    lost: Mutex<Option<(u64, u64)>>,
}

/// What foreign grants demand of a gateway about to change the volume.
pub(crate) enum Demand {
    /// Nothing, once these ended grants are deleted together with the change.
    Delete(Vec<Blob>),
    Revoke(Edits),
    /// Their holders to delete the grants, or this time to pass.
    Wait(Duration),
}

/// What a journal append changes.
#[derive(Default)]
struct Touched {
    all: bool,
    inodes: HashSet<u64>,
}

impl Touched {
    fn by(edits: &Edits) -> Self {
        let mut inodes: HashSet<_> = edits.rows.iter().map(|(key, _)| key_id(key)).collect();
        let mut all = false;
        for (low, high) in &edits.ranges {
            inodes.insert(key_id(low));
            // A range normally covers rows of one inode.
            all |= key_id(high) != key_id(low) && key_id(high) != key_id(low).wrapping_add(1);
        }
        Self { all, inodes }
    }

    fn any(&self, inodes: &[u64]) -> bool {
        self.all || inodes.is_empty() || inodes.iter().any(|ino| self.inodes.contains(ino))
    }
}

impl Grants {
    pub fn new(options: GrantOptions) -> Self {
        Self {
            options,
            foreign: Mutex::default(),
            busy: Mutex::new((Instant::now(), 0)),
            revoked: Mutex::default(),
            commits: watch::Sender::new(0),
            touched: Mutex::default(),
            used: Mutex::new(Time::now()),
            lost: Mutex::default(),
        }
    }

    /// What to ask for, if this gateway should hold a grant now. `lends` says
    /// whether it would lend attributes to the kernel.
    pub fn wanted(&self, lends: bool) -> Option<Terms> {
        let quiet = |at: Instant| at.elapsed() >= self.options.quiet;
        let millis = |time: Duration| (time.as_millis() as u32).max(1);
        (!self.options.term.is_zero() && self.foreign.lock().is_none_or(quiet)).then(|| Terms {
            term: millis(self.options.term),
            lent: if lends {
                // The last loan can be this much later than the last probe.
                millis(self.options.term + lend::TERM + lend::MARGIN)
            } else {
                0
            },
        })
    }

    /// Note that the grant spared a probe.
    pub fn used(&self) {
        *self.used.lock() = Time::now();
    }

    pub fn idle(&self) -> bool {
        self.used.lock().elapsed() >= IDLE
    }

    /// Count a probe that took this long. Returns whether it is time to ask
    /// for a grant. A distant journal cannot be confirmed often enough.
    pub fn probed(&self, took: Duration) -> bool {
        let mut busy = self.busy.lock();
        if busy.0.elapsed() >= Duration::from_secs(1) {
            *busy = (Instant::now(), 0);
        }
        busy.1 += 1;
        busy.1.is_multiple_of(self.options.probes.max(1))
            && took < self.options.term / 2
            && self.wanted(false).is_some()
    }

    /// Note a batch that another gateway committed.
    pub fn observe(&self, edits: &Edits) {
        if visible(edits) || edits.rows.iter().any(|(key, row)| revokes(key, row)) {
            *self.foreign.lock() = Some(Instant::now());
        }
    }

    /// Mark the start of a journal append. Dropping the mark ends it.
    pub fn commit(&self, edits: &Edits) -> impl Drop + '_ {
        struct Mark<'a>(&'a watch::Sender<u64>);
        impl Drop for Mark<'_> {
            fn drop(&mut self) {
                self.0.send_modify(|count| *count += 1);
            }
        }
        *self.touched.lock() = Touched::by(edits);
        self.commits.send_modify(|count| *count += 1);
        Mark(&self.commits)
    }

    /// Note that nobody knows whether the append at this position landed.
    pub fn lose(&self, position: (u64, u64)) {
        *self.lost.lock() = Some(position);
    }

    /// Whether a replica at `position` misses no commit of this gateway.
    pub fn complete(&self, position: (u64, u64)) -> bool {
        self.lost.lock().is_none_or(|lost| position > lost)
    }

    /// Whether an append under way changes one of these inodes. Without any
    /// inodes the answer covers the whole volume.
    pub fn changing(&self, inodes: &[u64]) -> bool {
        *self.commits.borrow() % 2 == 1 && self.touched.lock().any(inodes)
    }

    /// Wait for the outcome of the append under way if it changes one of
    /// these inodes.
    pub async fn settle(&self, inodes: &[u64]) {
        let count = *self.commits.borrow();
        if count % 2 == 1 && self.touched.lock().any(inodes) {
            // The sender lives as long as this borrow.
            let mut commits = self.commits.subscribe();
            let _ = commits.wait_for(|now| *now > count).await;
        }
    }

    /// What must happen to the grants in `catalog` before `session` may
    /// change the volume.
    pub fn demand(&self, catalog: &Catalog, session: u64) -> Demand {
        let (low, high) = grants();
        let mut foreign = catalog
            .range(&low, &high)
            .filter(|(key, _)| key_id(key) != session)
            .peekable();
        if foreign.peek().is_none() {
            return Demand::Delete(vec![]);
        }
        let mut seen = self.revoked.lock();
        let mut current = HashMap::new();
        let mut edits = Edits::default();
        let mut wait = Duration::ZERO;
        let mut ended = Vec::new();
        for (key, value) in foreign {
            // An unreadable record promises nothing that could be waited for.
            let Ok(grant) = decode::<Grant>(value) else {
                ended.push(key.clone());
                continue;
            };
            if !grant.revoked {
                let revoked = Grant {
                    revoked: true,
                    ..grant
                };
                edits.rows.push((key.clone(), Some(encode(&revoked))));
                continue;
            }
            let id = (key_id(key), grant.id);
            let since = seen.get(&id).copied().unwrap_or_else(Time::now);
            current.insert(id, since);
            // Allow for clocks that run at different rates.
            let term = Duration::from_millis(grant.term.max(grant.lent).into());
            let drained = term + term / 5 + Duration::from_millis(2);
            wait = wait.max(drained.saturating_sub(since.elapsed()));
            ended.push(key.clone());
        }
        *seen = current;
        if !edits.is_empty() {
            Demand::Revoke(edits)
        } else if !wait.is_zero() {
            Demand::Wait(wait)
        } else {
            Demand::Delete(ended)
        }
    }
}

/// Whether a read through another gateway could tell that this happened.
pub(crate) fn visible(edits: &Edits) -> bool {
    !edits.ranges.is_empty() || edits.rows.iter().any(|(key, row)| !invisible(key, row))
}

/// The grant with which `session` may skip probes.
pub(crate) fn held(catalog: &Catalog, session: u64) -> Option<Grant> {
    let grant: Grant = decode(catalog.get(&grant_key(session))?).ok()?;
    (!grant.revoked).then_some(grant)
}

/// Whether these edits record a grant for `session`.
pub(crate) fn granted_by(edits: &Edits, session: u64) -> bool {
    let key = grant_key(session);
    edits
        .rows
        .iter()
        .any(|(row, value)| **row == *key && value.is_some())
}

/// Whether another gateway revoked the grant of `session`.
pub(crate) fn revoked(catalog: &Catalog, session: u64) -> bool {
    let grant = catalog.get(&grant_key(session)).map(|row| decode(row));
    matches!(grant, Some(Ok(Grant { revoked: true, .. })))
}
