//! The SQLite interface. Each connection has its own [`Volume`].
//!
//! SQLite writes a transaction's pages when it commits and then syncs the file once,
//! which publishes them all together. So its rollback journal only has to undo changes
//! in memory, and is itself kept in memory, whatever the journal mode.
//!
//! No lock is taken. A transaction keeps the state it began with, and its commit is
//! refused if someone else committed since then.
use crate::{journal::Conflict, upkeep, volume::Volume, AppendClient};
use anyhow::{bail, ensure, Context as _, Result};
use rusqlite::ffi;
use std::{
    collections::HashSet,
    ffi::{c_char, c_int, c_void, CStr},
    ptr, slice,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{runtime::Handle, task::JoinHandle, time::timeout};

pub type Find = unsafe extern "C" fn(*const c_char) -> *mut ffi::sqlite3_vfs;
pub type Register = unsafe extern "C" fn(*mut ffi::sqlite3_vfs, c_int) -> c_int;

/// Commits and bytes after which a connection starts maintenance.
const COMMITS: u64 = 1024;
const BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct Options {
    /// Memory for pages of each connection, besides SQLite's own cache.
    pub cache: usize,
    /// How long replaced data stays available for `branch` and for transactions that
    /// are still reading it. `None` disables maintenance by connections.
    pub keep: Option<Duration>,
}

impl Default for Options {
    fn default() -> Self {
        let keep = Some(Duration::from_secs(24 * 60 * 60));
        Self {
            cache: 16 << 20,
            keep,
        }
    }
}

impl Options {
    /// Read `S3_APPEND_SQLITE_CACHE`, in MiB, and `S3_APPEND_SQLITE_KEEP`, such as
    /// `7d`, or `forever` for no maintenance.
    pub fn from_env() -> Result<Self> {
        let mut options = Self::default();
        if let Ok(cache) = std::env::var("S3_APPEND_SQLITE_CACHE") {
            let cache: usize = cache.parse().context("S3_APPEND_SQLITE_CACHE")?;
            options.cache = cache << 20;
        }
        match std::env::var("S3_APPEND_SQLITE_KEEP") {
            Ok(keep) if keep == "forever" => options.keep = None,
            Ok(keep) => {
                let keep = duration(&keep).context("S3_APPEND_SQLITE_KEEP")?;
                ensure!(
                    keep.as_secs() >= 60,
                    "S3_APPEND_SQLITE_KEEP must be at least 60s"
                );
                options.keep = Some(keep);
            }
            Err(_) => {}
        }
        Ok(options)
    }
}

/// Parse a duration such as `90s`, `10m`, `24h` or `7d`.
pub fn duration(text: &str) -> Result<Duration> {
    let unit = match text.chars().last() {
        Some('s') => 1,
        Some('m') => 60,
        Some('h') => 60 * 60,
        Some('d') => 24 * 60 * 60,
        _ => bail!("expected a number with s, m, h or d"),
    };
    let number: u64 = text[..text.len() - 1].parse()?;
    let seconds = number.checked_mul(unit).context("too long")?;
    Ok(Duration::from_secs(seconds))
}

struct Context {
    runtime: Handle,
    client: AppendClient,
    options: Options,
    /// Databases that a connection of this process is maintaining.
    busy: Arc<Mutex<HashSet<String>>>,
}

struct Database {
    context: &'static Context,
    name: String,
    volume: Volume,
    lock: c_int,
    /// The last commit failed. What SQLite writes to undo it must not be stored.
    refused: bool,
    upkeep: Option<JoinHandle<()>>,
}

enum Contents {
    Database(Box<Database>),
    /// A journal or temporary file.
    Memory(Vec<u8>),
}

#[repr(C)]
struct File {
    base: ffi::sqlite3_file,
    contents: *mut Contents,
}

static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    // Version 1 has no shared memory, so SQLite stays out of WAL mode.
    iVersion: 1,
    xClose: Some(close),
    xRead: Some(read),
    xWrite: Some(write),
    xTruncate: Some(truncate),
    xSync: Some(sync),
    xFileSize: Some(file_size),
    xLock: Some(lock),
    xUnlock: Some(unlock),
    xCheckReservedLock: Some(check_reserved),
    xFileControl: Some(control),
    xSectorSize: Some(sector_size),
    xDeviceCharacteristics: Some(characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

/// Make databases available to the SQLite in `rusqlite`, under this VFS name, for the
/// rest of the process. SQLite must not be called from threads that run Tokio tasks.
pub fn register(
    name: &CStr,
    runtime: Handle,
    client: AppendClient,
    options: Options,
) -> Result<()> {
    let (find, register) = (ffi::sqlite3_vfs_find, ffi::sqlite3_vfs_register);
    // SAFETY: both belong to the same SQLite.
    unsafe { install(find, register, name, runtime, client, options) }
}

/// # Safety
/// The functions must belong to the same SQLite library.
pub unsafe fn install(
    find: Find,
    register: Register,
    name: &CStr,
    runtime: Handle,
    client: AppendClient,
    options: Options,
) -> Result<()> {
    // SAFETY: the default VFS lives forever, and so do the leaked copy and context. The
    // functions kept from the default do not use its private data.
    let code = unsafe {
        let default = find(ptr::null());
        ensure!(!default.is_null(), "SQLite has no default VFS");
        let context = Context {
            runtime,
            client,
            options,
            busy: Arc::default(),
        };
        let vfs = Box::leak(Box::new(ffi::sqlite3_vfs {
            iVersion: 1,
            szOsFile: size_of::<File>() as c_int,
            mxPathname: 512,
            pNext: ptr::null_mut(),
            zName: Box::leak(name.to_owned().into_boxed_c_str()).as_ptr(),
            pAppData: Box::into_raw(Box::new(context)).cast(),
            xOpen: Some(open),
            xDelete: Some(delete),
            xAccess: Some(access),
            xFullPathname: Some(full_path),
            ..*default
        }));
        register(vfs, 0)
    };
    ensure!(code == ffi::SQLITE_OK, "could not register the VFS: {code}");
    Ok(())
}

impl Database {
    fn open(context: &'static Context, name: &str, make: bool) -> Result<Self> {
        let client = &context.client;
        let volume = context.runtime.block_on(async {
            if !upkeep::exists(client, name).await? {
                ensure!(make, "there is no database {name}");
                if let Err(error) = upkeep::create(client, name).await {
                    // Someone else can create it at the same moment.
                    ensure!(upkeep::exists(client, name).await?, error);
                }
            }
            Volume::open(client, name, context.options.cache).await
        })?;
        Ok(Self {
            context,
            name: name.to_owned(),
            volume,
            lock: 0,
            refused: false,
            upkeep: None,
        })
    }

    /// Publish what SQLite wrote, to commit a transaction or to undo one.
    fn sync(&mut self) -> c_int {
        if self.refused {
            return ffi::SQLITE_OK;
        }
        let runtime = &self.context.runtime;
        let volume = &mut self.volume;
        let result = runtime.block_on(async {
            volume.undo().await?;
            volume.commit().await
        });
        let Err(error) = result else {
            self.maintain();
            return ffi::SQLITE_OK;
        };
        self.refused = true;
        if !error.is::<Conflict>() {
            return code(Err(error), ffi::SQLITE_IOERR_FSYNC);
        }
        ffi::SQLITE_BUSY_SNAPSHOT
    }

    fn maintain(&mut self) {
        let Some(keep) = self.context.options.keep else {
            return;
        };
        let (state, written) = (&mut self.volume.state, &mut self.volume.written);
        if state.seq < state.checkpoint + COMMITS && *written < BYTES.max(2 * state.size) {
            return;
        }
        let busy = self.context.busy.clone();
        if !busy.lock().unwrap().insert(self.name.clone()) {
            return;
        }
        (state.checkpoint, *written) = (state.seq, 0);
        let (client, name) = (self.context.client.clone(), self.name.clone());
        self.upkeep = Some(self.context.runtime.spawn(async move {
            // Nothing depends on it, and a later commit starts it again.
            if let Err(error) = upkeep::maintain(&client, &name, keep).await {
                eprintln!("append-sqlite: maintenance of {name}: {error:#}");
            }
            busy.lock().unwrap().remove(&name);
        }));
    }
}

/// # Safety
/// `file` was opened by `open`, and SQLite uses it from one thread at a time.
unsafe fn contents<'a>(file: *mut ffi::sqlite3_file) -> &'a mut Contents {
    unsafe { &mut *(*file.cast::<File>()).contents }
}

fn code(result: Result<()>, failure: c_int) -> c_int {
    match result {
        Ok(()) => ffi::SQLITE_OK,
        Err(error) => {
            // SQLite has only a number for the caller.
            eprintln!("append-sqlite: {error:#}");
            failure
        }
    }
}

unsafe extern "C" fn open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    unsafe {
        // Without methods, SQLite does not call `close` for a file that failed to open.
        (*file).pMethods = ptr::null();
        let opened = if flags & ffi::SQLITE_OPEN_MAIN_DB == 0 || name.is_null() {
            Contents::Memory(Vec::new())
        } else {
            let context: &'static Context = &*(*vfs).pAppData.cast::<Context>();
            let make = flags & ffi::SQLITE_OPEN_CREATE != 0;
            let database = CStr::from_ptr(name).to_str();
            let database = database.context("the name is not UTF-8");
            match database.and_then(|name| Database::open(context, name, make)) {
                Ok(database) => Contents::Database(Box::new(database)),
                Err(error) => return code(Err(error), ffi::SQLITE_CANTOPEN),
            }
        };
        (*file.cast::<File>()).contents = Box::into_raw(Box::new(opened));
        (*file).pMethods = &METHODS;
        if !out_flags.is_null() {
            *out_flags = flags;
        }
        ffi::SQLITE_OK
    }
}

unsafe extern "C" fn close(file: *mut ffi::sqlite3_file) -> c_int {
    let contents = unsafe { Box::from_raw((*file.cast::<File>()).contents) };
    if let Contents::Database(mut database) = *contents {
        // A program that opens a database briefly must not cut off all maintenance.
        if let Some(upkeep) = database.upkeep.take() {
            let wait = async { timeout(Duration::from_secs(10), upkeep).await };
            let _ = database.context.runtime.block_on(wait);
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn read(
    file: *mut ffi::sqlite3_file,
    buffer: *mut c_void,
    length: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let output = unsafe { slice::from_raw_parts_mut(buffer.cast::<u8>(), length as usize) };
    let offset = offset as u64;
    let size = match unsafe { contents(file) } {
        Contents::Memory(bytes) => {
            output.fill(0);
            let rest = bytes.get(offset as usize..).unwrap_or_default();
            let n = rest.len().min(output.len());
            output[..n].copy_from_slice(&rest[..n]);
            bytes.len() as u64
        }
        Contents::Database(database) => {
            let result = database.volume.read_at(offset, output);
            if let Err(error) = database.context.runtime.block_on(result) {
                return code(Err(error), ffi::SQLITE_IOERR_READ);
            }
            database.volume.size()
        }
    };
    if offset + length as u64 > size {
        return ffi::SQLITE_IOERR_SHORT_READ;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn write(
    file: *mut ffi::sqlite3_file,
    buffer: *const c_void,
    length: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let source = unsafe { slice::from_raw_parts(buffer.cast::<u8>(), length as usize) };
    match unsafe { contents(file) } {
        Contents::Memory(bytes) => {
            let end = offset as usize + source.len();
            if bytes.len() < end {
                bytes.resize(end, 0);
            }
            bytes[offset as usize..end].copy_from_slice(source);
            ffi::SQLITE_OK
        }
        Contents::Database(database) => {
            let result = database.volume.write_at(offset as u64, source);
            let result = database.context.runtime.block_on(result);
            code(result, ffi::SQLITE_IOERR_WRITE)
        }
    }
}

unsafe extern "C" fn truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    match unsafe { contents(file) } {
        Contents::Memory(bytes) => {
            bytes.truncate(size as usize);
            ffi::SQLITE_OK
        }
        Contents::Database(database) => {
            let result = database.volume.set_size(size as u64);
            let result = database.context.runtime.block_on(result);
            code(result, ffi::SQLITE_IOERR_TRUNCATE)
        }
    }
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    match unsafe { contents(file) } {
        Contents::Memory(_) => ffi::SQLITE_OK,
        Contents::Database(database) => database.sync(),
    }
}

unsafe extern "C" fn file_size(file: *mut ffi::sqlite3_file, size: *mut i64) -> c_int {
    let length = match unsafe { contents(file) } {
        Contents::Memory(bytes) => bytes.len() as u64,
        Contents::Database(database) => database.volume.size(),
    };
    unsafe { *size = length as i64 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn lock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    if let Contents::Database(database) = unsafe { contents(file) } {
        if database.lock == 0 {
            let result = database.volume.refresh();
            if let Err(error) = database.context.runtime.block_on(result) {
                return code(Err(error), ffi::SQLITE_IOERR_LOCK);
            }
            database.refused = false;
        }
        database.lock = database.lock.max(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn unlock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    if let Contents::Database(database) = unsafe { contents(file) } {
        database.lock = database.lock.min(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn check_reserved(_: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    unsafe { *out = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn control(
    file: *mut ffi::sqlite3_file,
    operation: c_int,
    argument: *mut c_void,
) -> c_int {
    let Contents::Database(database) = (unsafe { contents(file) }) else {
        return ffi::SQLITE_NOTFOUND;
    };
    match operation {
        // Comes at each commit, even with `PRAGMA synchronous=OFF`.
        ffi::SQLITE_FCNTL_SYNC => database.sync(),
        ffi::SQLITE_FCNTL_PRAGMA => {
            // SAFETY: SQLite passes the pragma's name and its argument or null.
            let words = unsafe { slice::from_raw_parts(argument.cast::<*const c_char>(), 3) };
            let word = |i: usize| {
                let word = words[i];
                if word.is_null() {
                    return String::new();
                }
                unsafe { CStr::from_ptr(word) }
                    .to_string_lossy()
                    .to_lowercase()
            };
            // In exclusive mode SQLite does not tell others of its changes, and there
            // is no lock that would keep them out. Without a journal it cannot undo a
            // transaction that is refused.
            let refused = [("locking_mode", "exclusive"), ("journal_mode", "off")];
            if refused.contains(&(word(1).as_str(), word(2).as_str())) {
                return ffi::SQLITE_ERROR;
            }
            ffi::SQLITE_NOTFOUND
        }
        _ => ffi::SQLITE_NOTFOUND,
    }
}

unsafe extern "C" fn sector_size(_: *mut ffi::sqlite3_file) -> c_int {
    crate::journal::BLOCK as c_int
}

unsafe extern "C" fn characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    0
}

/// Files in memory go away when they are closed.
unsafe extern "C" fn delete(_: *mut ffi::sqlite3_vfs, _: *const c_char, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

/// SQLite asks this for journals that a crash left behind, which cannot exist.
unsafe extern "C" fn access(
    _: *mut ffi::sqlite3_vfs,
    _: *const c_char,
    _: c_int,
    out: *mut c_int,
) -> c_int {
    unsafe { *out = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn full_path(
    _: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    length: c_int,
    out: *mut c_char,
) -> c_int {
    unsafe {
        let name = CStr::from_ptr(name).to_bytes_with_nul();
        if name.len() > length as usize {
            return ffi::SQLITE_CANTOPEN;
        }
        ptr::copy_nonoverlapping(name.as_ptr().cast(), out, name.len());
    }
    ffi::SQLITE_OK
}
