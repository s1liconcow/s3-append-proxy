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
/// How many copies get help after a request had to wait.
const HELP: u32 = 64;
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
    /// How many more long copies should let another thread serve meanwhile.
    help: AtomicU32,
    resting: Mutex<Resting>,
    wake: Condvar,
    threads: usize,
}

#[derive(Default)]
struct Resting {
    threads: usize,
    /// How many of them should serve again.
    called: usize,
    /// Whether one of them looks at the device from time to time.
    looking: bool,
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
            help: AtomicU32::new(0),
            resting: Mutex::default(),
            wake: Condvar::new(),
            threads,
        }
    }

    /// Start to look for waiting requests here. Until then, all threads serve.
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
        } else if share < FEW && self.device.get().is_some() {
            self.alone.store(true, Ordering::Relaxed);
        }
        Handling(self)
    }

    /// Call this before work that takes much longer than the kernel needs to
    /// wake a thread. Another one then serves in the meantime.
    pub fn long(&self) {
        if self.alone.load(Ordering::Relaxed) {
            let mut resting = self.resting.lock();
            if self.last(&resting, 0) && resting.called < resting.threads {
                resting.called += 1;
                self.wake.notify_one();
            }
        }
    }

    /// Like `long`, for work that is only somewhat longer. A program that is
    /// alone would lose more than it gains, so this needs a reason.
    pub fn copy(&self) {
        let help = self.help.load(Ordering::Relaxed);
        if help > 0 {
            self.help.store(help - 1, Ordering::Relaxed);
            self.long();
        }
    }

    /// Whether no thread is free but for `mine` that ask.
    fn last(&self, resting: &Resting, mine: usize) -> bool {
        resting.threads - resting.called + self.busy.load(Ordering::Relaxed) + mine >= self.threads
    }

    /// Rest while one thread is enough and another one is free.
    fn rest(&self) {
        let mut resting = self.resting.lock();
        if self.last(&resting, 1) {
            return;
        }
        resting.threads += 1;
        while resting.called == 0 && self.alone.load(Ordering::Relaxed) {
            if resting.looking {
                self.wake.wait(&mut resting);
                continue;
            }
            resting.looking = true;
            let looked = self.wake.wait_for(&mut resting, LOOK).timed_out();
            resting.looking = false;
            // Either the mount has ended or a request waits for the thread
            // that serves.
            if looked && self.waiting() != Some(false) {
                break;
            }
        }
        resting.threads -= 1;
        resting.called = resting.called.saturating_sub(1);
        if !resting.looking {
            self.wake.notify_one();
        }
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
                readers.help.store(HELP, Ordering::Relaxed);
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

    /// A request that takes long and lets another thread serve.
    const LONG: u8 = 2;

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
                        if request[0] == LONG {
                            readers.long();
                            thread::sleep(Duration::from_millis(60));
                        }
                        thread::sleep(work);
                        device.write_all(&request).unwrap();
                    }
                })
            })
            .collect();
        (kernel, readers, threads)
    }

    /// Send single requests until one thread serves. On a busy machine a thread
    /// may still finish one when the next arrives, so their number varies.
    fn settle(kernel: &mut UnixStream, readers: &Readers) {
        for _ in 0..10_000 {
            let resting = readers.resting.lock();
            if resting.threads == 3 && resting.called == 0 {
                return;
            }
            drop(resting);
            kernel.write_all(&[1]).unwrap();
            kernel.read_exact(&mut [0]).unwrap();
            thread::sleep(Duration::from_micros(50));
        }
        panic!("more than one thread still serves");
    }

    #[test]
    fn one_thread_serves_until_requests_overlap() {
        let (mut kernel, readers, threads) = start(4, Duration::from_micros(200));
        let mut answers = [0; 4];
        for _ in 0..2 {
            settle(&mut kernel, &readers);
            for _ in 0..200 {
                kernel.write_all(&[1; 4]).unwrap();
                kernel.read_exact(&mut answers).unwrap();
            }
            let woken = (0..2000).any(|_| {
                thread::sleep(Duration::from_millis(1));
                readers.resting.lock().threads == 0
            });
            assert!(woken, "{} rest", readers.resting.lock().threads);
        }
        settle(&mut kernel, &readers);
        drop(kernel);
        drop(readers);
        for thread in threads {
            thread.join().unwrap();
        }
    }
    #[test]
    fn long_requests_do_not_hold_up_others() {
        let (mut kernel, readers, threads) = start(4, Duration::from_micros(200));
        let mut answer = [0];
        let mut ask = |kernel: &mut UnixStream, kinds: &[u8]| {
            kernel.write_all(kinds).unwrap();
            let mut order = Vec::new();
            for _ in kinds {
                kernel.read_exact(&mut answer).unwrap();
                order.push(answer[0]);
            }
            order
        };
        for _ in 0..3 {
            for _ in 0..3 {
                settle(&mut kernel, &readers);
                assert_eq!(ask(&mut kernel, &[LONG, 1, 1]), [1, 1, LONG]);
            }
            // The count of calls must survive a change to all threads.
            (0..5).for_each(|_| drop(ask(&mut kernel, &[LONG, LONG, 1, LONG])));
            (0..100).for_each(|_| drop(ask(&mut kernel, &[1; 4])));
        }
        settle(&mut kernel, &readers);
        drop(kernel);
        for thread in threads {
            thread.join().unwrap();
        }
    }
}
