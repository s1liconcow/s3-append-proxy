//! Configuration, the table of managed descriptors, and path routing.

use crate::native;
use libc::{c_char, c_int};
use s3afs::{
    protocol::{At, Attr, Kind, Lock, LockClass, LockKind, Request, Response},
    sys::{anchor, floor},
    Client, Errno, Reply,
};
use std::{
    collections::{HashMap, HashSet},
    ffi::CStr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
    },
};

pub struct Config {
    /// Components of the managed prefix.
    root: Vec<Vec<u8>>,
    pub client: Client,
}

/// One open description, shared by duplicated descriptors.
pub struct File {
    pub handle: u64,
    pub ino: u64,
    pub kind: Kind,
    /// Written through this process, so closing must report late failures.
    pub wrote: AtomicBool,
    #[cfg(target_os = "macos")]
    pub listing: Mutex<crate::macos::dirs::Listing>,
}

impl File {
    pub fn new(handle: u64, attr: &Attr) -> Self {
        Self {
            handle,
            ino: attr.ino,
            kind: attr.kind,
            wrote: false.into(),
            #[cfg(target_os = "macos")]
            listing: Mutex::default(),
        }
    }
}

#[derive(Default)]
struct Table {
    files: HashMap<c_int, Arc<File>>,
    cwd: Option<(c_int, u64)>,
    /// Inodes on which this process may hold record locks.
    locked: HashSet<u64>,
}

static CONFIG: OnceLock<Option<Config>> = OnceLock::new();
static TABLE: Mutex<Option<Table>> = Mutex::new(None);

const TRACKED: usize = 4096;
/// Which low descriptors may be managed. This spares other calls the lock.
static MANAGED: [AtomicU64; TRACKED / 64] = [const { AtomicU64::new(0) }; TRACKED / 64];

pub fn set_errno(code: c_int) {
    unsafe { *native::errno_location() = code };
}

pub fn errno() -> c_int {
    unsafe { *native::errno_location() }
}

/// Report a failure the way libc functions do.
pub fn fail<T: From<i8>>(code: Errno) -> T {
    set_errno(code);
    T::from(-1)
}

unsafe fn variable(name: &CStr) -> Option<Vec<u8>> {
    let value = libc::getenv(name.as_ptr());
    (!value.is_null()).then(|| CStr::from_ptr(value).to_bytes().to_vec())
}

pub fn components(path: &[u8]) -> Vec<Vec<u8>> {
    path.split(|byte| *byte == b'/')
        .filter(|name| !name.is_empty() && *name != b".")
        .map(<[u8]>::to_vec)
        .collect()
}

fn join(names: &[Vec<u8>]) -> Vec<u8> {
    let mut path = Vec::new();
    for name in names {
        path.push(b'/');
        path.extend_from_slice(name);
    }
    path
}

/// Drop `/private` where macOS has a symlink that leaves it out, such as `/tmp`.
fn logical<T: AsRef<[u8]>>(names: &[T]) -> &[T] {
    match names {
        [first, rest @ ..]
            if cfg!(target_os = "macos")
                && first.as_ref() == b"private"
                && rest
                    .first()
                    .is_some_and(|name| [&b"tmp"[..], b"var", b"etc"].contains(&name.as_ref())) =>
        {
            rest
        }
        _ => names,
    }
}

/// Set once the process can take part. macOS already calls this library while it
/// still prepares the C library, before there is an environment to read.
#[cfg(target_os = "macos")]
pub static STARTED: AtomicBool = AtomicBool::new(false);

pub fn config() -> Option<&'static Config> {
    #[cfg(target_os = "macos")]
    if !STARTED.load(Ordering::Relaxed) {
        return None;
    }
    CONFIG
        .get_or_init(|| unsafe {
            let root = components(&variable(c"S3AFS_ROOT")?);
            let socket = variable(c"S3AFS_SOCKET")?;
            let valid = !root.is_empty() && !root.iter().any(|name| name == b"..");
            valid.then(|| Config {
                root,
                client: Client::new(socket, true),
            })
        })
        .as_ref()
}

impl Config {
    pub fn call(&self, request: &Request) -> Result<Reply, Errno> {
        self.client.call(request, &[], &mut [])
    }

    /// The absolute path of the managed prefix.
    pub fn root(&self) -> Vec<u8> {
        join(&self.root)
    }

    fn parent(&self) -> Vec<u8> {
        join(&self.root[..self.root.len() - 1])
    }

    /// The part of an absolute path below the managed prefix, if it is there.
    fn strip(&self, path: &[u8]) -> Option<Vec<u8>> {
        let root = logical(&self.root);
        let mut seen: Vec<&[u8]> = Vec::new();
        let mut rest = path;
        loop {
            let seen_as = logical(&seen);
            let matches = seen_as.len() == root.len()
                && seen_as.iter().zip(root).all(|(a, b)| *a == b.as_slice());
            if matches {
                // Keep what follows verbatim, including a trailing slash.
                let mut inner = b"/".to_vec();
                inner.extend_from_slice(rest);
                return Some(inner);
            }
            let start = rest.iter().position(|byte| *byte != b'/')?;
            rest = &rest[start..];
            let end = rest
                .iter()
                .position(|byte| *byte == b'/')
                .unwrap_or(rest.len());
            let (name, after) = rest.split_at(end);
            rest = after;
            match name {
                b"." => {}
                b".." => drop(seen.pop()),
                name => seen.push(name),
            }
        }
    }
}

fn table() -> MutexGuard<'static, Option<Table>> {
    TABLE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn with_table<T>(change: impl FnOnce(&mut Table) -> T) -> T {
    change(table().get_or_insert_with(Table::default))
}

/// The managed file behind a descriptor, if there is one.
pub fn file(fd: c_int) -> Option<Arc<File>> {
    if fd < 0 {
        return None;
    }
    if let Some(word) = MANAGED.get(fd as usize / 64) {
        if word.load(Ordering::Acquire) & 1 << (fd % 64) == 0 {
            return None;
        }
    } else {
        config()?;
    }
    let file = with_table(|table| table.files.get(&fd).cloned())?;
    // A close this library did not see may have let the number be reused.
    if anchor(fd) == Some(file.handle) {
        return Some(file);
    }
    forget(fd);
    None
}

pub fn remember(fd: c_int, file: Arc<File>) {
    with_table(|table| table.files.insert(fd, file));
    if let Some(word) = MANAGED.get(fd as usize / 64) {
        word.fetch_or(1 << (fd % 64), Ordering::Release);
    }
}

pub fn forget(fd: c_int) -> Option<Arc<File>> {
    if fd < 0 {
        return None;
    }
    if let Some(word) = MANAGED.get(fd as usize / 64) {
        if word.fetch_and(!(1 << (fd % 64)), Ordering::AcqRel) & 1 << (fd % 64) == 0 {
            return None;
        }
    }
    with_table(|table| table.files.remove(&fd))
}

#[cfg(target_os = "linux")]
pub fn forget_range(first: c_int, last: c_int) {
    let fds: Vec<_> = with_table(|table| {
        let within = |fd: &&c_int| **fd >= first && **fd <= last;
        table.files.keys().filter(within).copied().collect()
    });
    for fd in fds {
        forget(fd);
    }
}

/// Run what must happen before a managed descriptor closes, and report an
/// earlier write that failed.
pub fn finish(file: &Arc<File>) -> Result<(), Errno> {
    let Some(config) = config() else {
        return Ok(());
    };
    if with_table(|table| table.locked.remove(&file.ino)) {
        // Closing any descriptor of a file drops the process's record locks.
        let lock = Lock {
            class: LockClass::Posix,
            kind: LockKind::Unlock,
            owner: 0,
            start: 0,
            end: u64::MAX,
            pid: 0,
        };
        let request = Request::Lock {
            handle: file.handle,
            lock,
            wait: false,
        };
        let _ = config.call(&request);
    }
    if file.wrote.swap(false, Ordering::Relaxed) {
        config.call(&Request::Sync {
            handle: file.handle,
        })?;
    }
    Ok(())
}

pub fn note_lock(ino: u64) {
    with_table(|table| table.locked.insert(ino));
}

/// Whether this library uses a descriptor for itself.
pub fn internal(fd: c_int) -> bool {
    fd >= floor()
        && config().is_some_and(|config| {
            config.client.owns(fd) || with_table(|t| t.cwd.is_some_and(|(cwd, _)| cwd == fd))
        })
}

pub fn cwd() -> Option<u64> {
    config()?;
    with_table(|table| table.cwd).map(|(_, handle)| handle)
}

pub fn set_cwd(cwd: Option<(c_int, u64)>) {
    let old = with_table(|table| std::mem::replace(&mut table.cwd, cwd));
    if let Some((fd, _)) = old {
        s3afs::client::close(fd);
    }
}

pub enum Route {
    Managed(At),
    Native,
}

/// Decide who serves a path.
pub unsafe fn route(dirfd: c_int, path: *const c_char) -> Route {
    let Some(config) = config().filter(|_| !path.is_null()) else {
        return Route::Native;
    };
    let path = CStr::from_ptr(path).to_bytes();
    route_bytes(config, dirfd, path)
}

unsafe fn route_bytes(config: &Config, dirfd: c_int, path: &[u8]) -> Route {
    if path.first() == Some(&b'/') {
        return match config.strip(path) {
            Some(path) => Route::Managed(At { dir: None, path }),
            None => Route::Native,
        };
    }
    let dir = if dirfd == libc::AT_FDCWD {
        cwd()
    } else {
        file(dirfd).map(|file| file.handle)
    };
    if dir.is_some() {
        let path = path.to_vec();
        return Route::Managed(At { dir, path });
    }
    // A relative path can still lead from an ordinary directory into the prefix.
    let saved = errno();
    let base = if dirfd == libc::AT_FDCWD {
        native::cwd()
    } else {
        native::dir(dirfd)
    };
    set_errno(saved);
    if let (Some(mut full), false) = (base, path.is_empty()) {
        full.push(b'/');
        full.extend_from_slice(path);
        if let Some(path) = config.strip(&full) {
            return Route::Managed(At { dir: None, path });
        }
    }
    Route::Native
}

/// How a path operation ended.
pub enum Outcome {
    Reply(Reply),
    Failed(Errno),
    /// Run the native operation on this path, or on the original one.
    Native(Option<Vec<u8>>),
}

/// Send a request about a path, following symlinks that leave the volume.
pub unsafe fn request(dirfd: c_int, path: *const c_char, build: impl Fn(At) -> Request) -> Outcome {
    let mut at = match route(dirfd, path) {
        Route::Managed(at) => at,
        Route::Native => return Outcome::Native(None),
    };
    let config = config().expect("routed by it");
    for _ in 0..40 {
        let target = match config.call(&build(at)) {
            Ok(Reply {
                response: Response::Redirect(target),
                ..
            }) => target,
            Ok(reply) => return Outcome::Reply(reply),
            Err(code) => return Outcome::Failed(code),
        };
        let full = if target.first() == Some(&b'/') {
            target
        } else {
            // Relative to the directory that contains the prefix.
            let mut full = config.parent();
            full.push(b'/');
            full.extend_from_slice(&target);
            full
        };
        at = match config.strip(&full) {
            Some(path) => At { dir: None, path },
            None => {
                let mut full = full;
                full.push(0);
                return Outcome::Native(Some(full));
            }
        };
    }
    Outcome::Failed(libc::ELOOP)
}

/// Handle a path operation that only succeeds or fails.
#[macro_export]
macro_rules! path_call {
    ($dirfd:expr, $path:expr, $build:expr, |$fd:ident, $native:ident| $fallback:expr) => {
        match $crate::state::request($dirfd, $path, $build) {
            $crate::state::Outcome::Reply(_) => 0,
            $crate::state::Outcome::Failed(code) => $crate::state::fail(code),
            $crate::state::Outcome::Native(path) => {
                let ($fd, $native) = $crate::state::native_target($dirfd, $path, &path);
                $fallback
            }
        }
    };
}

pub fn native_target(
    dirfd: c_int,
    path: *const c_char,
    redirected: &Option<Vec<u8>>,
) -> (c_int, *const c_char) {
    match redirected {
        Some(path) => (libc::AT_FDCWD, path.as_ptr().cast()),
        None => (dirfd, path),
    }
}

/// Keep both locks consistent in a forked child.
pub fn install_fork_handlers() {
    type Guards = (
        MutexGuard<'static, Option<Table>>,
        s3afs::client::Forking<'static>,
    );
    static mut HELD: Option<Guards> = None;
    unsafe extern "C" fn prepare() {
        if let Some(config) = config() {
            let table = table();
            HELD = Some((table, config.client.lock_for_fork()));
        }
    }
    unsafe extern "C" fn resume() {
        let held = &raw mut HELD;
        drop((*held).take());
    }
    unsafe { libc::pthread_atfork(Some(prepare), Some(resume), Some(resume)) };
}

/// Forget record locks, which a forked child does not inherit.
pub fn forget_locks() {
    with_table(|table| table.locked.clear());
}
