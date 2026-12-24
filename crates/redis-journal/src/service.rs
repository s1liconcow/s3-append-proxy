//! An append service in the Redis process, with the options of `append-proxy`.

use anyhow::{Context, Result};
use append_proxy::{
    server::{Args, Embedded},
    tier,
};
use clap::Parser;
use s3_proxy_client::append::AppendClient;
use std::{
    ffi::{c_char, c_int, CStr, OsStr},
    fs,
    mem::{self, MaybeUninit},
    os::{fd::RawFd, unix::ffi::OsStrExt},
    slice,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::runtime::{Builder, Runtime};

const TIMEOUT: Duration = Duration::from_secs(30);

static OPTIONS: Mutex<Option<Args>> = Mutex::new(None);
/// Files and sockets that the service opened first. These include the ones that
/// only one process can have, the listener and the lock on the disk.
static OPENED: OnceLock<Vec<Descriptor>> = OnceLock::new();

/// A descriptor and what it refers to, as another file may get its number.
type Descriptor = (RawFd, libc::dev_t, libc::ino_t);

fn describe(fd: RawFd) -> Option<Descriptor> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fstat fills the buffer if it succeeds, and takes any number.
    let stat = unsafe {
        if libc::fstat(fd, stat.as_mut_ptr()) != 0 {
            return None;
        }
        stat.assume_init()
    };
    Some((fd, stat.st_dev, stat.st_ino))
}

fn descriptors() -> Result<Vec<Descriptor>> {
    let entries = fs::read_dir("/dev/fd").context("list open files")?;
    let numbers = entries
        .map(|entry| Ok(entry?.file_name().to_string_lossy().parse()?))
        .collect::<Result<Vec<RawFd>>>()?;
    // The directory itself is closed again by now.
    Ok(numbers.into_iter().filter_map(describe).collect())
}

/// Request a service in this process. Exits if the options are invalid. Redis
/// may still fork into the background after this, so no thread starts here.
///
/// # Safety
/// `argv` holds `argc` strings that end with a zero byte. The first one is ignored.
#[no_mangle]
pub unsafe extern "C" fn s3_redis_service(argc: c_int, argv: *const *const c_char) {
    // SAFETY: see the C interface contract above.
    let options = unsafe { slice::from_raw_parts(argv, argc as usize) };
    let options = options[1..].iter().map(|option| {
        // SAFETY: as above.
        OsStr::from_bytes(unsafe { CStr::from_ptr(*option) }.to_bytes())
    });
    let command = [OsStr::new("append-proxy")].into_iter().chain(options);
    *OPTIONS.lock().unwrap() = Some(Args::parse_from(command));
}

/// Close what the child of a fork inherited from the service. The child can
/// outlive this process, and would keep the next one off the port and the disk.
#[no_mangle]
pub extern "C" fn s3_redis_forked() {
    for opened in OPENED.get().into_iter().flatten() {
        if describe(opened.0).as_ref() == Some(opened) {
            // SAFETY: only threads that do not exist in the child use this.
            unsafe { libc::close(opened.0) };
        }
    }
}

/// Open the service if one was requested, with a client that calls it directly.
/// Its threads also serve other processes at the listen address.
pub fn open() -> Result<Option<(Arc<Runtime>, AppendClient)>> {
    let Some(options) = OPTIONS.lock().unwrap().take() else {
        return Ok(None);
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "append_proxy=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let before = descriptors()?;
    let runtime = Arc::new(Builder::new_multi_thread().enable_all().build()?);
    let service = runtime.block_on(Embedded::open(options, TIMEOUT))?;
    let opened = descriptors()?
        .into_iter()
        .filter(|new| !before.contains(new));
    let _ = OPENED.set(opened.collect());
    let client = service.client();
    runtime.spawn(async {
        if let Err(error) = service.serve().await {
            tracing::error!("the append service stopped listening: {error:#}");
        }
    });
    // Redis waits for each commit, so its thread can also be the one that syncs.
    tier::wait_here();
    // An exit must not wait for a drain. The next start resumes it.
    mem::forget(runtime.clone());
    Ok(Some((runtime, client)))
}
