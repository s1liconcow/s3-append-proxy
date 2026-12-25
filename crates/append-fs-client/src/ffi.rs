//! C ABI declared in `include/s3afs.h`.

use crate::{
    protocol::{device_parts, At, Attr, Request, Response, SetAttr, Target, MAX_IO},
    Client, Errno,
};
use std::{
    ffi::{c_char, c_int, c_void, CStr},
    slice,
};

#[repr(C)]
pub struct WriteResult {
    start: u64,
    count: u64,
}

#[repr(C)]
pub struct DirEntry {
    ino: u64,
    kind: u8,
    name: [c_char; 256],
}

/// Fill a `struct stat` from inode attributes.
pub fn fill_stat(attr: &Attr, stat: &mut libc::stat) {
    *stat = unsafe { std::mem::zeroed() };
    stat.st_dev = DEVICE as _;
    stat.st_ino = attr.ino;
    stat.st_mode = (attr.kind.format() | attr.mode) as _;
    stat.st_nlink = attr.nlink as _;
    stat.st_uid = attr.uid;
    stat.st_gid = attr.gid;
    let (major, minor) = device_parts(attr.rdev);
    stat.st_rdev = libc::makedev(major as _, minor as _) as _;
    stat.st_size = attr.size as _;
    stat.st_blksize = BLOCK_SIZE as _;
    stat.st_blocks = attr.size.div_ceil(512) as _;
    let split = |time: i64| {
        (
            time.div_euclid(1_000_000_000),
            time.rem_euclid(1_000_000_000),
        )
    };
    (stat.st_atime, stat.st_atime_nsec) = split(attr.atime);
    (stat.st_mtime, stat.st_mtime_nsec) = split(attr.mtime);
    (stat.st_ctime, stat.st_ctime_nsec) = split(attr.ctime);
    #[cfg(target_os = "macos")]
    {
        // Volumes do not record when a file was created. It cannot be later
        // than any of these.
        let earliest = attr.mtime.min(attr.ctime);
        (stat.st_birthtime, stat.st_birthtime_nsec) = split(earliest);
    }
}

/// `st_dev` reported outside the kernel, chosen above any real device number.
pub const DEVICE: u64 = 0x5333_4146;
pub const BLOCK_SIZE: u32 = 1024 * 1024;

unsafe fn at(path: *const c_char) -> At {
    At {
        dir: None,
        path: CStr::from_ptr(path).to_bytes().to_vec(),
    }
}

fn status(result: Result<impl Sized, Errno>) -> c_int {
    match result {
        Ok(_) => 0,
        Err(code) => -code,
    }
}

unsafe fn stat(client: &Client, target: Target, out: *mut libc::stat) -> c_int {
    match client.call(&Request::Stat { target }, &[], &mut []) {
        Ok(reply) => match reply.response {
            Response::Attr(attr) => {
                fill_stat(&attr, &mut *out);
                0
            }
            _ => -libc::EPROTO,
        },
        Err(code) => -code,
    }
}

/// # Safety
/// `socket` must be a C string and `out` writable.
#[no_mangle]
pub unsafe extern "C" fn s3afs_connect(socket: *const c_char, out: *mut *mut Client) -> c_int {
    let client = Client::new(CStr::from_ptr(socket).to_bytes(), false);
    if let Err(code) = client.call(&Request::StatFs, &[], &mut []) {
        return -code;
    }
    *out = Box::into_raw(Box::new(client));
    0
}

/// # Safety
/// `client` must come from `s3afs_connect` and must not be used again.
#[no_mangle]
pub unsafe extern "C" fn s3afs_disconnect(client: *mut Client) {
    if !client.is_null() {
        drop(Box::from_raw(client));
    }
}

/// # Safety
/// Pointers must follow the contract in `s3afs.h`.
#[no_mangle]
pub unsafe extern "C" fn s3afs_open(
    client: &Client,
    path: *const c_char,
    flags: c_int,
    mode: u32,
    out: *mut u64,
) -> c_int {
    let request = Request::Open {
        at: at(path),
        flags,
        mode,
        anchor: false,
        resolve: 0,
    };
    match client.call(&request, &[], &mut []) {
        Ok(reply) => match reply.response {
            Response::Opened { handle, .. } => {
                *out = handle;
                0
            }
            _ => -libc::EPROTO,
        },
        Err(code) => -code,
    }
}

#[no_mangle]
pub extern "C" fn s3afs_close(client: &Client, handle: u64) -> c_int {
    status(client.call(&Request::Close { handle }, &[], &mut []))
}

/// # Safety
/// `buffer` must be writable for `length` bytes.
#[no_mangle]
pub unsafe extern "C" fn s3afs_pread(
    client: &Client,
    handle: u64,
    buffer: *mut c_void,
    length: usize,
    offset: u64,
) -> i64 {
    let length = length.min(MAX_IO);
    if length == 0 {
        return 0;
    }
    let into = slice::from_raw_parts_mut(buffer.cast(), length);
    let request = Request::Read {
        handle,
        offset: Some(offset),
        len: length as u32,
    };
    match client.call(&request, &[], into) {
        Ok(reply) => reply.data as i64,
        Err(code) => -i64::from(code),
    }
}

unsafe fn write(
    client: &Client,
    request: Request,
    buffer: *const c_void,
    length: usize,
) -> Result<WriteResult, Errno> {
    if length == 0 {
        return Ok(WriteResult { start: 0, count: 0 });
    }
    let data = slice::from_raw_parts(buffer.cast(), length.min(MAX_IO));
    match client.call(&request, data, &mut [])?.response {
        Response::Written { start, count } => Ok(WriteResult { start, count }),
        _ => Err(libc::EPROTO),
    }
}

/// # Safety
/// `buffer` must be readable for `length` bytes.
#[no_mangle]
pub unsafe extern "C" fn s3afs_pwrite(
    client: &Client,
    handle: u64,
    buffer: *const c_void,
    length: usize,
    offset: u64,
) -> i64 {
    let request = Request::Write {
        handle,
        offset: Some(offset),
        append: false,
        key: None,
    };
    match write(client, request, buffer, length) {
        Ok(result) => result.count as i64,
        Err(code) => -i64::from(code),
    }
}

/// # Safety
/// Pointers must follow the contract in `s3afs.h`.
#[no_mangle]
pub unsafe extern "C" fn s3afs_append(
    client: &Client,
    handle: u64,
    buffer: *const c_void,
    length: usize,
    key: *const c_char,
    out: *mut WriteResult,
) -> c_int {
    if length > MAX_IO {
        return -libc::EMSGSIZE;
    }
    let key = if key.is_null() {
        None
    } else {
        match CStr::from_ptr(key).to_str() {
            Ok(key) => Some(key.to_owned()),
            Err(_) => return -libc::EINVAL,
        }
    };
    let request = Request::Write {
        handle,
        offset: None,
        append: true,
        key,
    };
    match write(client, request, buffer, length) {
        Ok(result) => {
            if !out.is_null() {
                *out = result;
            }
            0
        }
        Err(code) => -code,
    }
}

#[no_mangle]
pub extern "C" fn s3afs_fsync(client: &Client, handle: u64) -> c_int {
    status(client.call(&Request::Sync { handle }, &[], &mut []))
}

/// # Safety
/// `out` must be writable.
#[no_mangle]
pub unsafe extern "C" fn s3afs_fstat(client: &Client, handle: u64, out: *mut libc::stat) -> c_int {
    stat(client, Target::Handle(handle), out)
}

#[no_mangle]
pub extern "C" fn s3afs_ftruncate(client: &Client, handle: u64, size: u64) -> c_int {
    let request = Request::SetAttr {
        target: Target::Handle(handle),
        set: SetAttr {
            size: Some(size),
            ..SetAttr::default()
        },
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// `path` must be a C string and `out` writable.
#[no_mangle]
pub unsafe extern "C" fn s3afs_stat(
    client: &Client,
    path: *const c_char,
    out: *mut libc::stat,
) -> c_int {
    stat(client, Target::Path(at(path), true), out)
}

/// # Safety
/// `path` must be a C string and `out` writable.
#[no_mangle]
pub unsafe extern "C" fn s3afs_lstat(
    client: &Client,
    path: *const c_char,
    out: *mut libc::stat,
) -> c_int {
    stat(client, Target::Path(at(path), false), out)
}

/// # Safety
/// `path` must be a C string.
#[no_mangle]
pub unsafe extern "C" fn s3afs_mkdir(client: &Client, path: *const c_char, mode: u32) -> c_int {
    status(client.call(&Request::Mkdir { at: at(path), mode }, &[], &mut []))
}

/// # Safety
/// `path` must be a C string.
#[no_mangle]
pub unsafe extern "C" fn s3afs_unlink(client: &Client, path: *const c_char) -> c_int {
    let request = Request::Unlink {
        at: at(path),
        dir: false,
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// `path` must be a C string.
#[no_mangle]
pub unsafe extern "C" fn s3afs_rmdir(client: &Client, path: *const c_char) -> c_int {
    let request = Request::Unlink {
        at: at(path),
        dir: true,
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// Both paths must be C strings.
#[no_mangle]
pub unsafe extern "C" fn s3afs_rename(
    client: &Client,
    from: *const c_char,
    to: *const c_char,
) -> c_int {
    let request = Request::Rename {
        from: at(from),
        to: at(to),
        noreplace: false,
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// Both paths must be C strings.
#[no_mangle]
pub unsafe extern "C" fn s3afs_link(
    client: &Client,
    from: *const c_char,
    to: *const c_char,
) -> c_int {
    let request = Request::Link {
        from: at(from),
        to: at(to),
        follow: false,
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// Both arguments must be C strings.
#[no_mangle]
pub unsafe extern "C" fn s3afs_symlink(
    client: &Client,
    target: *const c_char,
    path: *const c_char,
) -> c_int {
    let request = Request::Symlink {
        target: CStr::from_ptr(target).to_bytes().to_vec(),
        at: at(path),
    };
    status(client.call(&request, &[], &mut []))
}

/// # Safety
/// `buffer` must be writable for `length` bytes.
#[no_mangle]
pub unsafe extern "C" fn s3afs_readlink(
    client: &Client,
    path: *const c_char,
    buffer: *mut c_char,
    length: usize,
) -> i64 {
    match client.call(&Request::ReadLink { at: at(path) }, &[], &mut []) {
        Ok(reply) => match reply.response {
            Response::Path(target) => {
                let count = target.len().min(length);
                buffer.copy_from_nonoverlapping(target.as_ptr().cast(), count);
                count as i64
            }
            _ => -i64::from(libc::EPROTO),
        },
        Err(code) => -i64::from(code),
    }
}

/// # Safety
/// `entries` must be writable for `capacity` elements.
#[no_mangle]
pub unsafe extern "C" fn s3afs_readdir(
    client: &Client,
    handle: u64,
    position: u64,
    entries: *mut DirEntry,
    capacity: usize,
) -> i64 {
    match client.call(&Request::ReadDir { handle, position }, &[], &mut []) {
        Ok(reply) => match reply.response {
            Response::Entries(page) => {
                let count = page.len().min(capacity);
                for (index, entry) in page.into_iter().take(count).enumerate() {
                    let mut name = [0; 256];
                    for (slot, byte) in name.iter_mut().zip(&entry.name) {
                        *slot = *byte as c_char;
                    }
                    entries.add(index).write(DirEntry {
                        ino: entry.ino,
                        kind: entry.kind.dirent(),
                        name,
                    });
                }
                count as i64
            }
            _ => -i64::from(libc::EPROTO),
        },
        Err(code) => -i64::from(code),
    }
}
