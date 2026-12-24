//! The native Redis event loop calls this library at startup, at its
//! appendfsync-always barrier and around checkpoints. Only that thread owns the
//! journal cursor. A second thread uploads checkpoints and collects history.

mod checkpoints;
mod service;

use anyhow::{anyhow, ensure, Context, Result};
use append_journal::{Cut, Journal};
use checkpoints::{Status, Worker};
use s3_proxy_client::append::{AppendClient, Error};
use std::{
    cell::RefCell,
    env,
    fs::File,
    os::fd::{BorrowedFd, RawFd},
    slice,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};

/// Longest wait at startup for the Raft peers of a service in this process.
const ELECTION: Duration = Duration::from_secs(30);

struct State {
    runtime: Arc<Runtime>,
    journal: Journal,
    worker: Worker,
    cut: Option<Cut>,
}

thread_local! {
    static STATE: RefCell<Option<State>> = const { RefCell::new(None) };
}

fn report(result: Result<()>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("s3-append Redis journal: {error:#}");
            -1
        }
    }
}

fn with_state<T>(use_state: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
    STATE.with_borrow_mut(|state| {
        use_state(
            state
                .as_mut()
                .ok_or_else(|| anyhow!("journal is not open"))?,
        )
    })
}

fn unavailable(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<Error>(), Some(Error::Status(status)) if status.as_u16() == 503)
}

fn local_runtime() -> Result<Arc<Runtime>> {
    Ok(Arc::new(
        Builder::new_current_thread().enable_all().build()?,
    ))
}

/// # Safety
/// `fd` must be open for the duration of the call.
unsafe fn duplicate(fd: RawFd) -> Result<File> {
    // SAFETY: guaranteed by the caller. The clone has its own descriptor.
    Ok(File::from(
        unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?,
    ))
}

/// The service in this process, or else the one at the configured endpoint.
fn open_journal(service: Option<&AppendClient>) -> Result<Journal> {
    let name = env::var("S3_REDIS_NAME").context("set S3_REDIS_NAME to the database namespace")?;
    let client = match service {
        Some(client) => client.clone(),
        None => connect()?,
    };
    Journal::new(vec![client], "redis-aof/v1", &name)
}

fn connect() -> Result<AppendClient> {
    let endpoint = env::var("S3_REDIS_ENDPOINT")
        .context("set S3_REDIS_ENDPOINT to the append service origin")?;
    let uri: http::Uri = endpoint.parse().context("invalid append endpoint")?;
    let loopback = uri.host().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    let mut builder = AppendClient::builder(uri)
        .allow_http(loopback || env::var("S3_REDIS_ALLOW_HTTP").as_deref() == Ok("1"));
    if let Ok(token) = env::var("APPEND_BEARER_TOKEN") {
        builder = builder.bearer_token(token);
    }
    Ok(builder.build()?)
}

/// Recover into a new unlinked file and acquire a new writer position. Store the
/// size of the restored checkpoint, or zero, in `checkpoint_bytes`.
///
/// # Safety
/// Redis owns a writable, seekable, empty file at `fd` for the entire call, and
/// `checkpoint_bytes` is valid for a write.
#[no_mangle]
pub unsafe extern "C" fn s3_redis_recover(fd: RawFd, checkpoint_bytes: *mut u64) -> i32 {
    report((|| {
        let service = service::open()?;
        let runtime = match &service {
            Some((runtime, _)) => runtime.clone(),
            None => local_runtime()?,
        };
        let client = service.as_ref().map(|(_, client)| client);
        let mut journal = open_journal(client)?;
        // SAFETY: Redis supplies a live descriptor and retains its ownership.
        let mut replay = unsafe { duplicate(fd) }?;
        ensure!(
            replay.metadata()?.len() == 0,
            "replay file must start empty"
        );
        let started = Instant::now();
        let checkpoint = loop {
            let result = runtime.block_on(async {
                let checkpoint = journal.recover_latest(&mut replay).await?;
                journal.claim().await?;
                Ok::<_, anyhow::Error>(checkpoint)
            });
            match result {
                // Raft voters answer only once enough of them have started.
                Err(error)
                    if service.is_some() && unavailable(&error) && started.elapsed() < ELECTION =>
                {
                    thread::sleep(Duration::from_millis(100));
                }
                result => break result?,
            }
        };
        // SAFETY: see the C interface contract above.
        unsafe { checkpoint_bytes.write(checkpoint.as_ref().map_or(0, |c| c.bytes())) };
        // A runtime without threads makes progress only for the thread that waits on it.
        let background = match &service {
            Some(_) => runtime.clone(),
            None => local_runtime()?,
        };
        let worker = Worker::spawn(background, open_journal(client)?, checkpoint)?;
        STATE.with(|state| {
            state.replace(Some(State {
                runtime,
                journal,
                worker,
                cut: None,
            }))
        });
        Ok(())
    })())
}

/// Commit one complete Redis AOF flush before the event loop releases replies.
///
/// # Safety
/// `data` points at `len` initialized bytes in the event loop's AOF buffer,
/// which stays alive and immutable throughout this synchronous call.
#[no_mangle]
pub unsafe extern "C" fn s3_redis_commit(data: *const u8, len: usize) -> i32 {
    report(with_state(|state| {
        ensure!(
            !data.is_null() && len != 0 && len <= isize::MAX as usize,
            "invalid AOF buffer"
        );
        // SAFETY: see the C interface contract above.
        let bytes = unsafe { slice::from_raw_parts(data, len) };
        state.runtime.block_on(state.journal.commit_tracked(bytes))
    }))
}

/// Cut the journal at the current dataset. Redis must have flushed its AOF
/// buffer, and must fork before it commits again. An error leaves the journal
/// position unknown, as a failed commit does.
#[no_mangle]
pub extern "C" fn s3_redis_checkpoint_begin() -> i32 {
    report(with_state(|state| {
        ensure!(!state.worker.busy(), "a checkpoint is already in progress");
        state.cut = Some(state.runtime.block_on(state.journal.seal())?);
        Ok(())
    }))
}

/// Publish the dataset captured since `s3_redis_checkpoint_begin` in the
/// background. An error leaves the journal position unknown.
///
/// # Safety
/// `fd` is a complete, readable snapshot that nothing will modify.
#[no_mangle]
pub unsafe extern "C" fn s3_redis_checkpoint_publish(fd: RawFd) -> i32 {
    report(with_state(|state| {
        // SAFETY: see the C interface contract above.
        let file = unsafe { duplicate(fd) }?;
        let cut = state.cut.take().context("no checkpoint was started")?;
        let bytes = file.metadata()?.len();
        let snapshot = state
            .runtime
            .block_on(state.journal.reserve_snapshot(cut, bytes))?;
        state.worker.publish(snapshot, file);
        Ok(())
    }))
}

/// Return 1 once when a background publication succeeds, -1 once when it fails,
/// and otherwise 0.
#[no_mangle]
pub extern "C" fn s3_redis_checkpoint_poll() -> i32 {
    with_state(|state| Ok(state.worker.poll())).map_or(0, |status| match status {
        Status::Waiting => 0,
        Status::Published => 1,
        Status::Failed => -1,
    })
}

/// Whether replay has grown long in requests, whatever its size in bytes.
#[no_mangle]
pub extern "C" fn s3_redis_checkpoint_due() -> i32 {
    with_state(|state| Ok(state.worker.due(state.journal.part()))).map_or(0, i32::from)
}
