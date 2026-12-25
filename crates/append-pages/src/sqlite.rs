//! SQLite on a volume. A database file is a volume, and pages are fetched when read.
//!
//! SQLite writes a transaction's pages at commit and then syncs the file once. The
//! volume publishes them atomically at that sync, so no rollback journal has to be
//! stored: `PRAGMA journal_mode=MEMORY` is as safe as a journal on disk is elsewhere.
//!
//! Connections anywhere can use one database. A read transaction keeps the state it
//! began with. Of two overlapping write transactions, the second to commit gets
//! `SQLITE_BUSY_SNAPSHOT` and is rolled back. Repeat it.
use crate::{AppendClient, Conflict, Volume};
use anyhow::{ensure, Result};
use rusqlite::{ffi, Connection, OpenFlags};
use std::{
    ffi::{c_char, c_int, c_void, CStr},
    ptr, slice,
};
use tokio::runtime::Handle;

struct Context {
    runtime: Handle,
    client: AppendClient,
    cache: usize,
}

struct State {
    volume: Volume,
    lock: c_int,
    /// The commit was refused. What SQLite writes to undo it must not be stored.
    refused: bool,
}

#[repr(C)]
struct File {
    base: ffi::sqlite3_file,
    state: *mut State,
}

static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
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

/// Make databases available under this VFS name for the rest of the process.
pub fn register(name: &CStr, runtime: Handle, client: AppendClient, cache: usize) -> Result<()> {
    // SAFETY: the default VFS lives forever, and so do the leaked copy and context.
    // The functions kept from the default do not use its private data.
    let code = unsafe {
        let default = ffi::sqlite3_vfs_find(ptr::null());
        ensure!(!default.is_null(), "SQLite has no default VFS");
        let context = Context {
            runtime,
            client,
            cache,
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
        ffi::sqlite3_vfs_register(vfs, 0)
    };
    ensure!(code == ffi::SQLITE_OK, "could not register the VFS: {code}");
    Ok(())
}

/// Open a database whose volume exists, with the settings that this VFS needs.
pub fn connect(vfs: &str, name: &str) -> Result<Connection> {
    let connection = Connection::open_with_flags_and_vfs(name, OpenFlags::default(), vfs)?;
    connection.execute_batch("PRAGMA journal_mode=MEMORY; PRAGMA temp_store=MEMORY;")?;
    Ok(connection)
}

/// # Safety
/// `file` was opened by `open`, and SQLite uses it from one thread at a time.
unsafe fn state<'a>(file: *mut ffi::sqlite3_file) -> &'a mut State {
    unsafe { &mut *(*file.cast::<File>()).state }
}

fn code(result: Result<()>, failure: c_int) -> c_int {
    match result {
        Ok(()) => ffi::SQLITE_OK,
        Err(error) => {
            eprintln!("sqlite volume: {error:#}");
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
        // Journals and temporary files stay in memory. See `connect`.
        if flags & ffi::SQLITE_OPEN_MAIN_DB == 0 || name.is_null() {
            return ffi::SQLITE_CANTOPEN;
        }
        let context = &*(*vfs).pAppData.cast::<Context>();
        let Ok(name) = CStr::from_ptr(name).to_str() else {
            return ffi::SQLITE_CANTOPEN;
        };
        let (runtime, client) = (context.runtime.clone(), context.client.clone());
        match Volume::open(runtime, client, name, false, context.cache) {
            Ok(volume) => {
                let state = State {
                    volume,
                    lock: 0,
                    refused: false,
                };
                (*file.cast::<File>()).state = Box::into_raw(Box::new(state));
                (*file).pMethods = &METHODS;
                if !out_flags.is_null() {
                    *out_flags = flags;
                }
                ffi::SQLITE_OK
            }
            Err(error) => code(Err(error), ffi::SQLITE_CANTOPEN),
        }
    }
}

unsafe extern "C" fn close(file: *mut ffi::sqlite3_file) -> c_int {
    unsafe { drop(Box::from_raw((*file.cast::<File>()).state)) };
    ffi::SQLITE_OK
}

unsafe extern "C" fn read(
    file: *mut ffi::sqlite3_file,
    buffer: *mut c_void,
    length: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let state = unsafe { state(file) };
    let output = unsafe { slice::from_raw_parts_mut(buffer.cast::<u8>(), length as usize) };
    if let Err(error) = state.volume.read_at(offset as u64, output) {
        return code(Err(error), ffi::SQLITE_IOERR_READ);
    }
    if offset as u64 + length as u64 > state.volume.size() {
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
    let state = unsafe { state(file) };
    let bytes = unsafe { slice::from_raw_parts(buffer.cast::<u8>(), length as usize) };
    let result = state.volume.write_at(offset as u64, bytes);
    code(result.map(drop), ffi::SQLITE_IOERR_WRITE)
}

unsafe extern "C" fn truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    let result = unsafe { state(file) }.volume.set_size(size as u64);
    code(result, ffi::SQLITE_IOERR_TRUNCATE)
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    let state = unsafe { state(file) };
    if state.refused {
        return ffi::SQLITE_OK;
    }
    match state.volume.flush() {
        Err(error) if error.is::<Conflict>() => {
            state.refused = true;
            ffi::SQLITE_BUSY_SNAPSHOT
        }
        result => code(result, ffi::SQLITE_IOERR_FSYNC),
    }
}

unsafe extern "C" fn file_size(file: *mut ffi::sqlite3_file, size: *mut i64) -> c_int {
    unsafe { *size = state(file).volume.size() as i64 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn lock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    let state = unsafe { state(file) };
    if state.lock == 0 {
        if let Err(error) = state.volume.refresh() {
            return code(Err(error), ffi::SQLITE_IOERR_LOCK);
        }
        state.refused = false;
    }
    state.lock = state.lock.max(level);
    ffi::SQLITE_OK
}

unsafe extern "C" fn unlock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    let state = unsafe { state(file) };
    state.lock = state.lock.min(level);
    ffi::SQLITE_OK
}

unsafe extern "C" fn check_reserved(_: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    unsafe { *out = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn control(_: *mut ffi::sqlite3_file, _: c_int, _: *mut c_void) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn sector_size(_: *mut ffi::sqlite3_file) -> c_int {
    crate::BLOCK as c_int
}

unsafe extern "C" fn characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    0
}

unsafe extern "C" fn delete(_: *mut ffi::sqlite3_vfs, _: *const c_char, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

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
