//! Background publication and collection on a thread with its own connections.

use anyhow::Result;
use append_journal::{Checkpoint, Journal, Reservation};
use s3_proxy_client::append::Error;
use std::{
    fs::File,
    sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError},
    thread,
    time::Duration,
};
use tokio::runtime::{Builder, Runtime};

/// Replaying a part costs a few requests even if its commits were tiny. Allow at
/// least this many, and more when the checkpoint itself takes longer to read.
const MIN_PARTS: u64 = 1024;
const SNAPSHOT_REQUEST: u64 = 1024 * 1024;
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(300);

type Job = (Reservation, File);
/// The extent of a published checkpoint, or `None` if publication failed.
type Outcome = Option<(u64, u64)>;

pub enum Status {
    Waiting,
    Published,
    Failed,
}

pub struct Worker {
    jobs: Sender<Job>,
    outcomes: Receiver<Outcome>,
    busy: bool,
    first_part: u64,
    bytes: u64,
}

fn extent(checkpoint: &Checkpoint) -> (u64, u64) {
    (checkpoint.first_part(), checkpoint.bytes())
}

impl Worker {
    /// `latest` is the restored checkpoint. An earlier process may have stopped
    /// before it finished collecting the history that this one covers.
    pub fn spawn(journal: Journal, latest: Option<Checkpoint>) -> Result<Self> {
        let (jobs, inbox) = mpsc::channel();
        let (outbox, outcomes) = mpsc::channel();
        let (first_part, bytes) = latest.as_ref().map_or((0, 0), extent);
        let runtime = Builder::new_current_thread().enable_all().build()?;
        thread::Builder::new()
            .name("s3-checkpoint".into())
            .spawn(move || run(&runtime, journal, latest, &inbox, &outbox))?;
        Ok(Self {
            jobs,
            outcomes,
            busy: false,
            first_part,
            bytes,
        })
    }

    pub fn busy(&self) -> bool {
        self.busy
    }

    pub fn publish(&mut self, snapshot: Reservation, file: File) {
        // If the thread is gone, `poll` reports the failure.
        let _ = self.jobs.send((snapshot, file));
        self.busy = true;
    }

    pub fn poll(&mut self) -> Status {
        if !self.busy {
            return Status::Waiting;
        }
        let outcome = match self.outcomes.try_recv() {
            Ok(outcome) => outcome,
            Err(TryRecvError::Empty) => return Status::Waiting,
            Err(TryRecvError::Disconnected) => None,
        };
        self.busy = false;
        match outcome {
            Some((first_part, bytes)) => {
                (self.first_part, self.bytes) = (first_part, bytes);
                Status::Published
            }
            None => Status::Failed,
        }
    }

    pub fn due(&self, part: u64) -> bool {
        !self.busy && part - self.first_part >= MIN_PARTS.max(self.bytes / SNAPSHOT_REQUEST)
    }
}

fn run(
    runtime: &Runtime,
    mut journal: Journal,
    mut uncollected: Option<Checkpoint>,
    inbox: &Receiver<Job>,
    outbox: &Sender<Outcome>,
) {
    let mut delay = Duration::ZERO;
    loop {
        let job = if uncollected.is_some() {
            inbox.recv_timeout(delay)
        } else {
            inbox.recv().map_err(|_| RecvTimeoutError::Disconnected)
        };
        match job {
            Ok((snapshot, file)) => {
                let result = runtime.block_on(journal.publish_snapshot(&snapshot, &file));
                let outcome = match result {
                    Ok(checkpoint) => {
                        let extent = extent(&checkpoint);
                        uncollected = Some(checkpoint);
                        delay = Duration::ZERO;
                        Some(extent)
                    }
                    Err(error) => {
                        eprintln!("s3-append Redis checkpoint: {error:#}");
                        None
                    }
                };
                if outbox.send(outcome).is_err() {
                    return;
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                let Some(checkpoint) = &uncollected else {
                    continue;
                };
                match runtime.block_on(journal.collect_history(checkpoint)) {
                    Ok(retired) => {
                        if retired > 0 {
                            eprintln!(
                                "s3-append Redis cleanup: retired {retired} obsolete objects"
                            );
                        }
                        uncollected = None;
                    }
                    Err(error) if unsupported(&error) => {
                        eprintln!(
                            "s3-append Redis cleanup: this append service does not allow \
                             retirement, so old journal data stays in storage"
                        );
                        uncollected = None;
                    }
                    Err(error) => {
                        // An SSD tier refuses until it has drained the object.
                        delay = (delay * 2).clamp(FIRST_RETRY, LAST_RETRY);
                        eprintln!(
                            "s3-append Redis cleanup: {error:#}. Retrying in {}s",
                            delay.as_secs()
                        );
                    }
                }
            }
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// The DELETE route is off by default, and a shared WAL never supports it.
fn unsupported(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<Error>(), Some(Error::Status(status))
        if matches!(status.as_u16(), 400 | 405))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_length_scales_with_the_checkpoint() {
        let (jobs, _) = mpsc::channel();
        let (_, outcomes) = mpsc::channel();
        let mut worker = Worker {
            jobs,
            outcomes,
            busy: false,
            first_part: 5,
            bytes: 1,
        };
        assert!(!worker.due(5 + MIN_PARTS - 1) && worker.due(5 + MIN_PARTS));
        worker.bytes = 4096 * SNAPSHOT_REQUEST;
        assert!(!worker.due(5 + 4095) && worker.due(5 + 4096));
        worker.busy = true;
        assert!(!worker.due(u64::MAX));
        // A worker that is gone reports its publication as failed, once.
        assert!(matches!(worker.poll(), Status::Failed));
        assert!(matches!(worker.poll(), Status::Waiting));
    }
}
