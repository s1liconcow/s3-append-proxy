//! The native Redis event loop calls this library at startup and at its
//! appendfsync-always barrier. Only that thread owns the journal cursor.

use anyhow::{anyhow, ensure, Context, Result};
use append_journal::Journal;
use s3_proxy_client::append::AppendClient;
use std::{
    cell::RefCell,
    env,
    fs::File,
    os::fd::{BorrowedFd, RawFd},
    slice,
};
use tokio::runtime::{Builder, Runtime};

thread_local! {
    static STATE: RefCell<Option<(Runtime, Journal)>> = const { RefCell::new(None) };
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

/// Recover into a new unlinked file and acquire a new writer position.
///
/// # Safety
/// Redis owns a writable, seekable, empty file at `fd` for the entire call.
#[no_mangle]
pub unsafe extern "C" fn s3_redis_recover(fd: RawFd) -> i32 {
    report((|| {
        let endpoint = env::var("S3_REDIS_ENDPOINT")
            .context("set S3_REDIS_ENDPOINT to the append service origin")?;
        let name =
            env::var("S3_REDIS_NAME").context("set S3_REDIS_NAME to the database namespace")?;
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
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let mut journal = Journal::new(vec![builder.build()?], "redis-aof/v1", &name)?;
        // SAFETY: Redis supplies a live descriptor and retains its ownership.
        let mut replay = File::from(unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?);
        ensure!(
            replay.metadata()?.len() == 0,
            "replay file must start empty"
        );
        runtime.block_on(journal.recover_and_claim(&mut replay))?;
        STATE.with(|state| state.replace(Some((runtime, journal))));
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
    report(STATE.with_borrow_mut(|state| {
        let (runtime, journal) = state
            .as_mut()
            .ok_or_else(|| anyhow!("journal is not open"))?;
        ensure!(
            !data.is_null() && len != 0 && len <= isize::MAX as usize,
            "invalid AOF buffer"
        );
        // SAFETY: see the C interface contract above.
        let bytes = unsafe { slice::from_raw_parts(data, len) };
        runtime.block_on(journal.commit(bytes))
    }))
}
