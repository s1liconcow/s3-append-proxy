//! Decides how many threads take requests from the kernel.
//!
//! The kernel hands requests to waiting threads in turn. For a program that
//! waits for each answer, every request then runs on another CPU, whose caches
//! know nothing of the last one. So one thread serves until requests overlap.
use parking_lot::{Condvar, Mutex};
use std::{
    os::fd::{AsRawFd, OwnedFd},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
        OnceLock,
    },
    time::{Duration, Instant},
};

/// Share of overlapping requests, in thousandths, from which all threads
/// serve, and below which only one does.
const MANY: u32 = 350;
const FEW: u32 = 150;
/// How many recent requests the share covers, roughly.
const RECENT: u32 = 32;
/// A program needs longer than this, in nanoseconds, to get its answer and
/// send its next request.
const NEXT: u64 = 4000;
/// How often a resting thread looks whether the mount has ended.
const LOOK: Duration = Duration::from_millis(100);

pub struct Readers {
    device: OnceLock<OwnedFd>,
    /// Threads that are handling a request.
    busy: AtomicUsize,
    overlapping: AtomicU32,
    /// When a thread last finished a request, in nanoseconds after `since`.
    finished: AtomicU64,
    since: Instant,
    /// Whether a request waited for the only thread that serves.
    waited: AtomicBool,
    alone: AtomicBool,
    /// Threads that rest.
    resting: Mutex<usize>,
    wake: Condvar,
    threads: usize,
}

/// A request in progress on this thread.
pub struct Handling<'a>(&'a Readers);

impl Readers {
    pub fn new(threads: usize) -> Self {
        Self {
            device: OnceLock::new(),
            busy: AtomicUsize::new(0),
            overlapping: AtomicU32::new(0),
            finished: AtomicU64::new(0),
            since: Instant::now(),
            waited: AtomicBool::new(false),
            alone: AtomicBool::new(false),
            resting: Mutex::new(0),
            wake: Condvar::new(),
            threads,
        }
    }

    /// Start to look for waiting requests here.
    pub fn watch(&self, device: OwnedFd) {
        let _ = self.device.set(device);
    }

    fn now(&self) -> u64 {
        self.since.elapsed().as_nanos() as u64
    }

    /// Whether another request waits, or None if the mount has ended.
    fn waiting(&self) -> Option<bool> {
        let Some(device) = self.device.get() else {
            return Some(false);
        };
        let mut poll = libc::pollfd {
            fd: device.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `poll` is one valid entry, and the call does not block.
        let ready = unsafe { libc::poll(&mut poll, 1, 0) };
        (poll.revents & (libc::POLLERR | libc::POLLHUP) == 0).then_some(ready > 0)
    }

    /// Call this before handling a request.
    pub fn begin(&self) -> Handling<'_> {
        let others = self.busy.fetch_add(1, Ordering::Relaxed);
        let waited = self.waited.swap(false, Ordering::Relaxed);
        let overlaps = waited
            || others > 0
            || self
                .now()
                .saturating_sub(self.finished.load(Ordering::Relaxed))
                < NEXT;
        // Lost updates between threads do not matter.
        let share = self.overlapping.load(Ordering::Relaxed);
        let sample = if overlaps { 1000 } else { 0 };
        let share = (share * (RECENT - 1) + sample) / RECENT;
        self.overlapping.store(share, Ordering::Relaxed);
        if self.alone.load(Ordering::Relaxed) {
            if share >= MANY {
                let _resting = self.resting.lock();
                self.alone.store(false, Ordering::Relaxed);
                self.wake.notify_all();
            }
        } else if share < FEW {
            self.alone.store(true, Ordering::Relaxed);
        }
        Handling(self)
    }

    /// Rest while one thread is enough, unless this is the last one.
    fn rest(&self) {
        let mut resting = self.resting.lock();
        if *resting + 1 >= self.threads {
            return;
        }
        *resting += 1;
        while self.alone.load(Ordering::Relaxed) {
            let timeout = self.wake.wait_for(&mut resting, LOOK).timed_out();
            if timeout && self.waiting().is_none() {
                break;
            }
        }
        *resting -= 1;
    }
}

impl Drop for Handling<'_> {
    /// The request must have its answer, or a task that will answer it.
    fn drop(&mut self) {
        let readers = self.0;
        readers.finished.store(readers.now(), Ordering::Relaxed);
        readers.busy.fetch_sub(1, Ordering::Relaxed);
        if readers.alone.load(Ordering::Relaxed) && !std::thread::panicking() {
            if readers.waiting() == Some(true) {
                readers.waited.store(true, Ordering::Relaxed);
            }
            readers.rest();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream,
        sync::Arc,
        thread,
    };

    /// Stands for the device: a byte is a request, and closing ends the mount.
    fn start(
        threads: usize,
        work: Duration,
    ) -> (UnixStream, Arc<Readers>, Vec<thread::JoinHandle<()>>) {
        let (kernel, device) = UnixStream::pair().unwrap();
        let readers = Arc::new(Readers::new(threads));
        readers.watch(device.try_clone().unwrap().into());
        let threads = (0..threads)
            .map(|_| {
                let (readers, mut device) = (readers.clone(), device.try_clone().unwrap());
                thread::spawn(move || {
                    let mut request = [0];
                    while device.read(&mut request).is_ok_and(|count| count == 1) {
                        let _handling = readers.begin();
                        thread::sleep(work);
                        device.write_all(&request).unwrap();
                    }
                })
            })
            .collect();
        (kernel, readers, threads)
    }

    #[test]
    fn one_thread_serves_until_requests_overlap() {
        let (mut kernel, readers, threads) = start(4, Duration::from_micros(200));
        let resting = |wanted: usize| {
            for _ in 0..2000 {
                if *readers.resting.lock() == wanted {
                    return true;
                }
                thread::sleep(Duration::from_millis(1));
            }
            false
        };
        let mut answers = [0; 4];
        for _ in 0..2 {
            for _ in 0..200 {
                kernel.write_all(&[1]).unwrap();
                kernel.read_exact(&mut answers[..1]).unwrap();
            }
            assert!(resting(3), "{} rest", readers.resting.lock());
            for _ in 0..200 {
                kernel.write_all(&[1; 4]).unwrap();
                kernel.read_exact(&mut answers).unwrap();
            }
            assert!(resting(0), "{} rest", readers.resting.lock());
        }
        for _ in 0..200 {
            kernel.write_all(&[1]).unwrap();
            kernel.read_exact(&mut answers[..1]).unwrap();
        }
        assert!(resting(3));
        drop(kernel);
        drop(readers);
        for thread in threads {
            thread.join().unwrap();
        }
    }
}
