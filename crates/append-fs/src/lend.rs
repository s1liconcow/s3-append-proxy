//! File attributes that the kernel keeps for a while.
//!
//! With strict freshness the kernel asks for a file's attributes before each
//! use, which it makes of every directory on every path. While this gateway
//! holds a read grant, it lends them to the kernel for a moment instead, and
//! remembers which. It recalls them
//!
//! - before it sends a commit that changes them, since others can see that
//!   commit before its reply arrives here, and
//! - when another gateway revokes the grant. Only then does this gateway give
//!   up the grant, which the other waits for.
//!
//! Should this gateway die or hang instead, the other gateway waits until what
//! was lent has expired. The kernel counts from when the calling thread gets to
//! run, so that wait includes a margin.
//!
//! A reply can still be on its way to the kernel when its attributes are
//! recalled. The kernel drops such a reply for an inode that it knows. For one
//! that it does not know yet, the recall fails and is tried again.

use crate::grant::Time;
use parking_lot::Mutex;
use std::{collections::HashMap, io, time::Duration};

/// How long the kernel may use what it was lent.
pub(crate) const TERM: Duration = Duration::from_millis(100);
/// A thread may take this long to run after the reply that it waits for.
pub(crate) const MARGIN: Duration = Duration::from_millis(150);

/// Makes the kernel forget the attributes of an inode.
pub(crate) type Recall = Box<dyn Fn(u64) -> io::Result<()> + Send + Sync>;

#[derive(Default)]
pub(crate) struct Lent {
    kernel: Mutex<Option<Recall>>,
    /// When the attributes of each inode were last lent.
    inodes: Mutex<HashMap<u64, Time>>,
}

impl Lent {
    /// Start lending to a kernel, or stop because it unmounted the volume.
    pub fn connect(&self, kernel: Option<Recall>) {
        let mut current = self.kernel.lock();
        self.inodes.lock().clear();
        *current = kernel;
    }

    pub fn connected(&self) -> bool {
        self.kernel.lock().is_some()
    }

    /// Note that these attributes may be lent. The caller must do this before
    /// it checks that it may, so that a recall cannot miss them.
    pub fn record(&self, ino: u64) {
        let mut inodes = self.inodes.lock();
        if inodes.len() >= 1024 && inodes.len() == inodes.capacity() {
            inodes.retain(|_, at| !expired(*at));
        }
        inodes.insert(ino, Time::now());
    }

    /// Return once the kernel has none of these attributes any more.
    pub async fn recall(&self, inodes: impl IntoIterator<Item = u64>) {
        let mut left: Vec<_> = {
            let lent = self.inodes.lock();
            inodes
                .into_iter()
                .filter_map(|ino| lent.get(&ino).map(|at| (ino, *at)))
                .collect()
        };
        loop {
            left.retain(|(ino, at)| {
                let kernel = self.kernel.lock();
                let told = |recall: &Recall| recall(*ino).is_ok();
                let done = expired(*at) || kernel.as_ref().is_none_or(told);
                if done {
                    let mut lent = self.inodes.lock();
                    if lent.get(ino) == Some(at) {
                        lent.remove(ino);
                    }
                }
                !done
            });
            if left.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    pub async fn recall_all(&self) {
        let inodes: Vec<_> = self.inodes.lock().keys().copied().collect();
        self.recall(inodes).await;
    }
}

fn expired(lent: Time) -> bool {
    lent.elapsed() >= TERM + MARGIN
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    };

    #[tokio::test]
    async fn a_recall_is_repeated_until_the_kernel_knows_the_inode() {
        let lent = Lent::default();
        let calls = Arc::new(AtomicU32::new(0));
        let counter = calls.clone();
        lent.connect(Some(Box::new(move |ino| {
            // The kernel learns of inode 2 only later, and never of inode 3.
            let call = counter.fetch_add(1, Ordering::Relaxed);
            match ino {
                1 => Ok(()),
                2 if call > 4 => Ok(()),
                _ => Err(io::ErrorKind::NotFound.into()),
            }
        })));
        for ino in [1, 2] {
            lent.record(ino);
        }
        lent.recall([1, 2, 9]).await;
        assert!(calls.load(Ordering::Relaxed) > 5);
        let started = Time::now();
        lent.recall_all().await;
        assert!(started.elapsed() < TERM);
        let started = Time::now();
        lent.record(3);
        lent.recall_all().await;
        assert!(started.elapsed() >= TERM + MARGIN);
        // Without a mount there is nobody to ask.
        lent.record(3);
        lent.connect(None);
        let started = Time::now();
        lent.recall_all().await;
        assert!(started.elapsed() < TERM);
    }
}
