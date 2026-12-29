//! Hybrid logical clock. A timestamp is close to the time of day, and always later than
//! every timestamp that this process has seen before, whatever the clocks of the hosts say.
use serde::{Deserialize, Serialize};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

/// Milliseconds since 1970 in the upper 48 bits, and a counter in the lower 16.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Timestamp(pub u64);

impl Timestamp {
    pub fn new(ms: u64, tick: u16) -> Self {
        Self(ms << 16 | u64::from(tick))
    }

    pub fn ms(self) -> u64 {
        self.0 >> 16
    }

    pub fn tick(self) -> u16 {
        self.0 as u16
    }
}

/// The time of day in milliseconds since 1970.
pub fn wall() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}

/// The latest timestamp that this process has made or seen.
static LAST: AtomicU64 = AtomicU64::new(0);

/// Later than everything seen so far. A full counter carries into the milliseconds.
pub fn next() -> Timestamp {
    next_at(&LAST, wall())
}

fn next_at(last: &AtomicU64, wall: u64) -> Timestamp {
    let wall = Timestamp::new(wall, 0).0;
    let step = |last: u64| Some(wall.max(last + 1));
    let last = last.try_update(Ordering::SeqCst, Ordering::SeqCst, step);
    let last = last.unwrap_or_else(|last| last);
    Timestamp(wall.max(last + 1))
}

/// Learn of a timestamp from elsewhere.
pub fn observe(seen: Timestamp) {
    LAST.fetch_max(seen.0, Ordering::SeqCst);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_only_grow() {
        let last = AtomicU64::new(0);
        assert_eq!(next_at(&last, 1000), Timestamp::new(1000, 0));
        assert_eq!(next_at(&last, 1000), Timestamp::new(1000, 1));
        // The clock was set back.
        assert_eq!(next_at(&last, 400), Timestamp::new(1000, 2));
        // Another host is ahead.
        last.fetch_max(Timestamp::new(2000, u16::MAX).0, Ordering::SeqCst);
        assert_eq!(next_at(&last, 1001), Timestamp::new(2001, 0));
        assert_eq!(next_at(&last, 3000), Timestamp::new(3000, 0));
    }
}
