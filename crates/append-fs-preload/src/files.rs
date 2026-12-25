//! Opening, reading, writing, duplicating and locking files.

#[cfg(target_os = "linux")]
use crate::streams;
use crate::{export, native, next, process::umask_value, state::*};
use libc::{c_char, c_int, c_ulong, c_void, iovec, mode_t, off_t, size_t, ssize_t};
#[cfg(target_os = "linux")]
use libc::{c_long, c_uint};
use s3afs::{
    protocol::{Lock, LockClass, LockKind, Request, Response, MAX_IO},
    sys,
};
use std::{
    slice,
    sync::{atomic::Ordering, Arc},
};

/// Open a managed path, or return `None` with the path to open natively.
pub unsafe fn open_managed(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
    mode: mode_t,
) -> Result<Result<c_int, c_int>, Option<Vec<u8>>> {
    open_resolved(dirfd, path, flags, mode, 0)
}

/// Like `open_managed`, with the `RESOLVE_` flags of `openat2`.
pub unsafe fn open_resolved(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
    mode: mode_t,
    resolve: u64,
) -> Result<Result<c_int, c_int>, Option<Vec<u8>>> {
    #[cfg(target_os = "linux")]
    let temporary = flags & libc::O_TMPFILE == libc::O_TMPFILE;
    #[cfg(target_os = "macos")]
    let temporary = false;
    let outcome = request(dirfd, path, |at| Request::Open {
        at,
        flags,
        mode: native::bits(mode) & !umask_value(),
        anchor: true,
        resolve,
    });
    match outcome {
        Outcome::Native(path) => Err(path),
        Outcome::Reply(_) | Outcome::Failed(_) if temporary => Ok(Err(libc::ENOTSUP)),
        Outcome::Failed(code) => Ok(Err(code)),
        Outcome::Reply(reply) => {
            let (Response::Opened { handle, attr, .. }, Some(fd)) = (reply.response, reply.fd)
            else {
                return Ok(Err(libc::EPROTO));
            };
            // Descriptors arrive with close-on-exec set.
            if flags & libc::O_CLOEXEC == 0 {
                sys::fcntl(fd, libc::F_SETFD, 0);
            }
            remember(fd, Arc::new(File::new(handle, &attr)));
            Ok(Ok(fd))
        }
    }
}

pub unsafe fn open_any(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    match open_managed(dirfd, path, flags, mode) {
        Ok(Ok(fd)) => fd,
        Ok(Err(code)) => fail(code),
        Err(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            let fd = next!(openat(dirfd => c_int, path => *const c_char, flags => c_int, mode => mode_t) -> c_int);
            // The number may have been managed and closed behind our back.
            forget(fd);
            fd
        }
    }
}

// The variadic mode argument arrives in the same register as a fixed one.
#[cfg(target_os = "linux")]
export!(open | open64(path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_any(libc::AT_FDCWD, path, flags, mode)
});
#[cfg(target_os = "linux")]
export!(openat | openat64(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_any(dirfd, path, flags, mode)
});
#[cfg(target_os = "linux")]
export!(__open_2 | __open64_2(path: *const c_char, flags: c_int) -> c_int {
    open_any(libc::AT_FDCWD, path, flags, 0)
});
#[cfg(target_os = "linux")]
export!(__openat_2 | __openat64_2(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int {
    open_any(dirfd, path, flags, 0)
});
export!(creat | creat64(path: *const c_char, mode: mode_t) -> c_int {
    open_any(libc::AT_FDCWD, path, libc::O_CREAT | libc::O_WRONLY | libc::O_TRUNC, mode)
});

export!(close(fd: c_int) -> c_int {
    if internal(fd) {
        return fail(libc::EBADF);
    }
    let result = match file(fd) {
        Some(file) => {
            let result = finish(&file);
            forget(fd);
            result
        }
        None => Ok(()),
    };
    #[cfg(target_os = "linux")]
    streams::replaced(fd, false);
    let closed = next!(close(fd => c_int) -> c_int);
    match result {
        Err(code) if closed == 0 => fail(code),
        _ => closed,
    }
});

unsafe fn read_managed(
    file: &File,
    buffer: *mut c_void,
    count: size_t,
    offset: Option<off_t>,
) -> ssize_t {
    let offset = match offset {
        Some(offset) if offset < 0 => return fail::<i64>(libc::EINVAL) as ssize_t,
        offset => offset.map(|offset| offset as u64),
    };
    let count = count.min(MAX_IO);
    let into: &mut [u8] = if count == 0 {
        &mut []
    } else {
        slice::from_raw_parts_mut(buffer.cast(), count)
    };
    let request = Request::Read {
        handle: file.handle,
        offset,
        len: count as u32,
    };
    let config = config().expect("a managed file exists");
    match config.client.call(&request, &[], into) {
        Ok(reply) => reply.data as ssize_t,
        Err(code) => fail::<i64>(code) as ssize_t,
    }
}

unsafe fn write_managed(file: &File, data: &[u8], offset: Option<off_t>) -> ssize_t {
    let offset = match offset {
        Some(offset) if offset < 0 => return fail::<i64>(libc::EINVAL) as ssize_t,
        offset => offset.map(|offset| offset as u64),
    };
    let request = Request::Write {
        handle: file.handle,
        offset,
        append: false,
        key: None,
    };
    let config = config().expect("a managed file exists");
    file.wrote.store(true, Ordering::Relaxed);
    let data = &data[..data.len().min(MAX_IO)];
    match config.client.call(&request, data, &mut []) {
        Ok(reply) => match reply.response {
            Response::Written { count, .. } => count as ssize_t,
            _ => fail::<i64>(libc::EPROTO) as ssize_t,
        },
        Err(code) => fail::<i64>(code) as ssize_t,
    }
}

unsafe fn bytes<'a>(buffer: *const c_void, count: size_t) -> &'a [u8] {
    if count == 0 {
        &[]
    } else {
        slice::from_raw_parts(buffer.cast(), count)
    }
}

export!(read(fd: c_int, buffer: *mut c_void, count: size_t) -> ssize_t {
    match file(fd) {
        Some(file) => read_managed(&file, buffer, count, None),
        None => next!(read(fd => c_int, buffer => *mut c_void, count => size_t) -> ssize_t),
    }
});
#[cfg(target_os = "linux")]
export!(__read_chk(fd: c_int, buffer: *mut c_void, count: size_t, size: size_t) -> ssize_t {
    match file(fd) {
        Some(file) => read_managed(&file, buffer, count.min(size), None),
        None => next!(__read_chk(fd => c_int, buffer => *mut c_void, count => size_t, size => size_t) -> ssize_t),
    }
});
export!(pread | pread64(fd: c_int, buffer: *mut c_void, count: size_t, offset: off_t) -> ssize_t {
    match file(fd) {
        Some(file) => read_managed(&file, buffer, count, Some(offset)),
        None => next!(pread64(fd => c_int, buffer => *mut c_void, count => size_t, offset => off_t) -> ssize_t),
    }
});
#[cfg(target_os = "linux")]
export!(__pread_chk | __pread64_chk(fd: c_int, buffer: *mut c_void, count: size_t, offset: off_t, size: size_t) -> ssize_t {
    match file(fd) {
        Some(file) => read_managed(&file, buffer, count.min(size), Some(offset)),
        None => next!(__pread64_chk(fd => c_int, buffer => *mut c_void, count => size_t, offset => off_t, size => size_t) -> ssize_t),
    }
});
export!(write(fd: c_int, buffer: *const c_void, count: size_t) -> ssize_t {
    match file(fd) {
        Some(file) => write_managed(&file, bytes(buffer, count), None),
        None => next!(write(fd => c_int, buffer => *const c_void, count => size_t) -> ssize_t),
    }
});
export!(pwrite | pwrite64(fd: c_int, buffer: *const c_void, count: size_t, offset: off_t) -> ssize_t {
    match file(fd) {
        Some(file) => write_managed(&file, bytes(buffer, count), Some(offset)),
        None => next!(pwrite64(fd => c_int, buffer => *const c_void, count => size_t, offset => off_t) -> ssize_t),
    }
});

/// Total length of a vector, limited to one request.
unsafe fn vector<'a>(parts: *const iovec, count: c_int) -> Result<(&'a [iovec], usize), c_int> {
    if !(0..=1024).contains(&count) {
        return Err(libc::EINVAL);
    }
    let parts = if count == 0 {
        &[]
    } else {
        slice::from_raw_parts(parts, count as usize)
    };
    let mut total = 0usize;
    for part in parts {
        total = total.checked_add(part.iov_len).ok_or(libc::EINVAL)?;
    }
    Ok((parts, total.min(MAX_IO)))
}

unsafe fn read_vector(
    file: &File,
    parts: *const iovec,
    count: c_int,
    offset: Option<off_t>,
) -> ssize_t {
    let (parts, total) = match vector(parts, count) {
        Ok(vector) => vector,
        Err(code) => return fail::<i64>(code) as ssize_t,
    };
    let mut buffer = vec![0u8; total];
    let read = read_managed(file, buffer.as_mut_ptr().cast(), total, offset);
    let mut rest = &buffer[..read.max(0) as usize];
    for part in parts {
        let (head, tail) = rest.split_at(rest.len().min(part.iov_len));
        if !head.is_empty() {
            part.iov_base
                .cast::<u8>()
                .copy_from_nonoverlapping(head.as_ptr(), head.len());
        }
        rest = tail;
    }
    read
}

unsafe fn write_vector(
    file: &File,
    parts: *const iovec,
    count: c_int,
    offset: Option<off_t>,
) -> ssize_t {
    let (parts, total) = match vector(parts, count) {
        Ok(vector) => vector,
        Err(code) => return fail::<i64>(code) as ssize_t,
    };
    let mut buffer = Vec::with_capacity(total);
    for part in parts {
        let count = part.iov_len.min(total - buffer.len());
        buffer.extend_from_slice(bytes(part.iov_base, count));
    }
    write_managed(file, &buffer, offset)
}

export!(readv(fd: c_int, parts: *const iovec, count: c_int) -> ssize_t {
    match file(fd) {
        Some(file) => read_vector(&file, parts, count, None),
        None => next!(readv(fd => c_int, parts => *const iovec, count => c_int) -> ssize_t),
    }
});
export!(writev(fd: c_int, parts: *const iovec, count: c_int) -> ssize_t {
    match file(fd) {
        Some(file) => write_vector(&file, parts, count, None),
        None => next!(writev(fd => c_int, parts => *const iovec, count => c_int) -> ssize_t),
    }
});
export!(preadv | preadv64(fd: c_int, parts: *const iovec, count: c_int, offset: off_t) -> ssize_t {
    match file(fd) {
        Some(file) => read_vector(&file, parts, count, Some(offset)),
        None => next!(preadv64(fd => c_int, parts => *const iovec, count => c_int, offset => off_t) -> ssize_t),
    }
});
export!(pwritev | pwritev64(fd: c_int, parts: *const iovec, count: c_int, offset: off_t) -> ssize_t {
    match file(fd) {
        Some(file) => write_vector(&file, parts, count, Some(offset)),
        None => next!(pwritev64(fd => c_int, parts => *const iovec, count => c_int, offset => off_t) -> ssize_t),
    }
});

pub unsafe fn seek(file: &File, offset: off_t, whence: c_int) -> off_t {
    let request = Request::Seek {
        handle: file.handle,
        offset,
        whence,
    };
    match config().expect("a managed file exists").call(&request) {
        Ok(reply) => match reply.response {
            Response::Offset(offset) => offset as off_t,
            _ => fail(libc::EPROTO),
        },
        Err(code) => fail(code),
    }
}

#[cfg(target_os = "linux")]
export!(lseek | lseek64(fd: c_int, offset: off_t, whence: c_int) -> off_t {
    match file(fd) {
        Some(file) => seek(&file, offset, whence),
        None => next!(lseek64(fd => c_int, offset => off_t, whence => c_int) -> off_t),
    }
});

pub fn sync(file: &File) -> c_int {
    let request = Request::Sync {
        handle: file.handle,
    };
    match config().expect("a managed file exists").call(&request) {
        Ok(_) => 0,
        Err(code) => fail(code),
    }
}

export!(fsync(fd: c_int) -> c_int {
    match file(fd) {
        Some(file) => sync(&file),
        None => next!(fsync(fd => c_int) -> c_int),
    }
});
export!(fdatasync(fd: c_int) -> c_int {
    match file(fd) {
        Some(file) => sync(&file),
        None => next!(fdatasync(fd => c_int) -> c_int),
    }
});

/// Give a new descriptor the same meaning as the one it was copied from.
pub fn copied(from: Option<Arc<File>>, to: c_int) -> c_int {
    if to >= 0 {
        match from {
            Some(file) => remember(to, file),
            None => drop(forget(to)),
        }
    }
    to
}

export!(dup(fd: c_int) -> c_int {
    let source = file(fd);
    copied(source, next!(dup(fd => c_int) -> c_int))
});

/// Prepare to replace `to`, which closes it.
fn replace(from: c_int, to: c_int) -> (Option<Arc<File>>, Option<Arc<File>>) {
    if to >= sys::floor() {
        if let Some(config) = config() {
            config.client.disconnect();
        }
    }
    (file(from), file(to))
}

fn replaced(source: Option<Arc<File>>, victim: Option<Arc<File>>, from: c_int, to: c_int) {
    if from != to {
        if let Some(victim) = victim {
            // The descriptor is gone, so a late write error has nowhere to go.
            let _ = finish(&victim);
        }
        #[cfg(target_os = "linux")]
        streams::replaced(to, source.is_some());
        copied(source, to);
    }
}

export!(dup2(from: c_int, to: c_int) -> c_int {
    let (source, victim) = replace(from, to);
    let result = next!(dup2(from => c_int, to => c_int) -> c_int);
    if result >= 0 {
        replaced(source, victim, from, to);
    }
    result
});
#[cfg(target_os = "linux")]
export!(dup3(from: c_int, to: c_int, flags: c_int) -> c_int {
    let (source, victim) = replace(from, to);
    let result = next!(dup3(from => c_int, to => c_int, flags => c_int) -> c_int);
    if result >= 0 {
        replaced(source, victim, from, to);
    }
    result
});

const READ: c_int = libc::F_RDLCK as _;
const WRITE: c_int = libc::F_WRLCK as _;
const UNLOCK: c_int = libc::F_UNLCK as _;

unsafe fn record_lock(file: &File, command: c_int, request: &mut libc::flock) -> c_int {
    let config = config().expect("a managed file exists");
    let base = match c_int::from(request.l_whence) {
        libc::SEEK_SET => 0,
        libc::SEEK_CUR => seek(file, 0, libc::SEEK_CUR),
        libc::SEEK_END => match config.call(&Request::Stat {
            target: s3afs::protocol::Target::Handle(file.handle),
        }) {
            Ok(reply) => match reply.response {
                Response::Attr(attr) => attr.size as off_t,
                _ => return fail(libc::EPROTO),
            },
            Err(code) => return fail(code),
        },
        _ => return fail(libc::EINVAL),
    };
    let Some(mut start) = base.checked_add(request.l_start) else {
        return fail(libc::EOVERFLOW);
    };
    let mut end = start.saturating_add(request.l_len);
    if request.l_len < 0 {
        (start, end) = (end, start);
    }
    if start < 0 {
        return fail(libc::EINVAL);
    }
    let kind = match c_int::from(request.l_type) {
        READ => LockKind::Shared,
        WRITE => LockKind::Exclusive,
        UNLOCK => LockKind::Unlock,
        _ => return fail(libc::EINVAL),
    };
    let lock = Lock {
        class: LockClass::Posix,
        kind,
        owner: 0,
        start: start as u64,
        end: if request.l_len == 0 {
            u64::MAX
        } else {
            end as u64
        },
        pid: libc::getpid() as u32,
    };
    if command == libc::F_GETLK {
        let query = Request::GetLock {
            handle: file.handle,
            lock,
        };
        return match config.call(&query) {
            Ok(reply) => {
                match reply.response {
                    Response::Lock(Some(held)) => {
                        request.l_type = match held.kind {
                            LockKind::Shared => libc::F_RDLCK as _,
                            _ => libc::F_WRLCK as _,
                        };
                        request.l_whence = libc::SEEK_SET as _;
                        request.l_start = held.start as off_t;
                        request.l_len = match held.end {
                            u64::MAX => 0,
                            end => (end - held.start) as off_t,
                        };
                        request.l_pid = held.pid as _;
                    }
                    _ => request.l_type = libc::F_UNLCK as _,
                }
                0
            }
            Err(code) => fail(code),
        };
    }
    if kind != LockKind::Unlock {
        note_lock(file.ino);
    }
    let request = Request::Lock {
        handle: file.handle,
        lock,
        wait: command == libc::F_SETLKW,
    };
    match config.call(&request) {
        Ok(_) => 0,
        Err(code) => fail(code),
    }
}

pub unsafe fn control(file: Arc<File>, fd: c_int, command: c_int, argument: c_ulong) -> c_int {
    let raw = || sys::fcntl(fd, command, argument as usize);
    let flags = |set| {
        let request = Request::Flags {
            handle: file.handle,
            set,
        };
        match config().expect("a managed file exists").call(&request) {
            Ok(reply) => match reply.response {
                Response::Flags(flags) => Ok(flags),
                _ => Err(libc::EPROTO),
            },
            Err(code) => Err(code),
        }
    };
    match command {
        libc::F_DUPFD | libc::F_DUPFD_CLOEXEC => {
            let result = raw();
            copied(Some(file), result)
        }
        libc::F_GETFD | libc::F_SETFD => raw(),
        libc::F_GETFL => match flags(None) {
            Ok(flags) => flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_CLOEXEC),
            Err(code) => fail(code),
        },
        libc::F_SETFL => match flags(Some(argument as c_int)) {
            Ok(_) => 0,
            Err(code) => fail(code),
        },
        libc::F_GETLK | libc::F_SETLK | libc::F_SETLKW => {
            let request = argument as *mut libc::flock;
            if request.is_null() {
                return fail(libc::EFAULT);
            }
            record_lock(&file, command, &mut *request)
        }
        #[cfg(target_os = "macos")]
        _ => crate::macos::files::control(&file, command, argument),
        #[cfg(target_os = "linux")]
        _ => fail(libc::EINVAL),
    }
}

#[cfg(target_os = "linux")]
export!(fcntl | fcntl64(fd: c_int, command: c_int, argument: c_ulong) -> c_int {
    match file(fd) {
        Some(file) => control(file, fd, command, argument),
        None => {
            let result = next!(fcntl64(fd => c_int, command => c_int, argument => c_ulong) -> c_int);
            if matches!(command, libc::F_DUPFD | libc::F_DUPFD_CLOEXEC) {
                copied(None, result);
            }
            result
        }
    }
});

export!(flock(fd: c_int, operation: c_int) -> c_int {
    let Some(file) = file(fd) else {
        return next!(flock(fd => c_int, operation => c_int) -> c_int);
    };
    let kind = match operation & !libc::LOCK_NB {
        libc::LOCK_SH => LockKind::Shared,
        libc::LOCK_EX => LockKind::Exclusive,
        libc::LOCK_UN => LockKind::Unlock,
        _ => return fail(libc::EINVAL),
    };
    let lock = Lock {
        class: LockClass::Flock,
        kind,
        owner: 0,
        start: 0,
        end: u64::MAX,
        pid: libc::getpid() as u32,
    };
    let request = Request::Lock {
        handle: file.handle,
        lock,
        wait: operation & libc::LOCK_NB == 0,
    };
    match config().expect("a managed file exists").call(&request) {
        Ok(_) => 0,
        Err(code) => fail(code),
    }
});

export!(lockf | lockf64(fd: c_int, command: c_int, length: off_t) -> c_int {
    let Some(file) = file(fd) else {
        return next!(lockf64(fd => c_int, command => c_int, length => off_t) -> c_int);
    };
    let mut request: libc::flock = std::mem::zeroed();
    request.l_whence = libc::SEEK_CUR as _;
    request.l_len = length;
    request.l_type = libc::F_WRLCK as _;
    match command {
        libc::F_LOCK => record_lock(&file, libc::F_SETLKW, &mut request),
        libc::F_TLOCK => record_lock(&file, libc::F_SETLK, &mut request),
        libc::F_ULOCK => {
            request.l_type = libc::F_UNLCK as _;
            record_lock(&file, libc::F_SETLK, &mut request)
        }
        libc::F_TEST => match record_lock(&file, libc::F_GETLK, &mut request) {
            0 if c_int::from(request.l_type) == UNLOCK => 0,
            0 => fail(libc::EACCES),
            error => error,
        },
        _ => fail(libc::EINVAL),
    }
});

/// A private mapping holds a copy of the file, taken now. Whether such a mapping
/// sees later changes is unspecified, so this needs no coherence with others.
unsafe fn map_copy(
    file: &File,
    address: *mut c_void,
    length: size_t,
    protection: c_int,
    flags: c_int,
    offset: off_t,
) -> *mut c_void {
    let writable = libc::PROT_READ | libc::PROT_WRITE;
    // Others describe files and are refused here.
    #[cfg(target_os = "macos")]
    let flags = flags & (libc::MAP_PRIVATE | libc::MAP_FIXED);
    let flags = flags | libc::MAP_ANONYMOUS;
    let map = sys::mmap(address, length, writable, flags, -1, 0);
    if map == libc::MAP_FAILED {
        return map;
    }
    let mut done = 0;
    while done < length {
        let at = offset + done as off_t;
        match read_managed(file, map.add(done), length - done, Some(at)) {
            0 => break,
            count if count > 0 => done += count as usize,
            _ => {
                let code = errno();
                libc::munmap(map, length);
                set_errno(code);
                return libc::MAP_FAILED;
            }
        }
    }
    if protection != writable && libc::mprotect(map, length, protection) != 0 {
        libc::munmap(map, length);
        return libc::MAP_FAILED;
    }
    map
}

export!(mmap | mmap64(address: *mut c_void, length: size_t, protection: c_int, flags: c_int, fd: c_int, offset: off_t) -> *mut c_void {
    if flags & libc::MAP_ANONYMOUS == 0 {
        if let Some(file) = file(fd) {
            if flags & (libc::MAP_SHARED | libc::MAP_PRIVATE) == libc::MAP_PRIVATE {
                return map_copy(&file, address, length, protection, flags, offset);
            }
            set_errno(libc::ENODEV);
            return libc::MAP_FAILED;
        }
    }
    // Called during startup, before symbol lookup is safe.
    sys::mmap(address, length, protection, flags, fd, offset)
});

// Callers fall back to ordinary reads and writes after these errors.
#[cfg(target_os = "linux")]
export!(sendfile | sendfile64(out: c_int, input: c_int, offset: *mut off_t, count: size_t) -> ssize_t {
    if file(out).is_some() || file(input).is_some() {
        return fail::<i64>(libc::EINVAL) as ssize_t;
    }
    next!(sendfile64(out => c_int, input => c_int, offset => *mut off_t, count => size_t) -> ssize_t)
});
#[cfg(target_os = "linux")]
export!(copy_file_range(input: c_int, from: *mut off_t, out: c_int, to: *mut off_t, count: size_t, flags: c_uint) -> ssize_t {
    if file(out).is_some() || file(input).is_some() {
        return fail::<i64>(libc::EXDEV) as ssize_t;
    }
    next!(copy_file_range(input => c_int, from => *mut off_t, out => c_int, to => *mut off_t, count => size_t, flags => c_uint) -> ssize_t)
});
#[cfg(target_os = "linux")]
export!(splice(input: c_int, from: *mut off_t, out: c_int, to: *mut off_t, count: size_t, flags: c_uint) -> ssize_t {
    if file(out).is_some() || file(input).is_some() {
        return fail::<i64>(libc::EINVAL) as ssize_t;
    }
    next!(splice(input => c_int, from => *mut off_t, out => c_int, to => *mut off_t, count => size_t, flags => c_uint) -> ssize_t)
});
#[cfg(target_os = "linux")]
export!(posix_fadvise | posix_fadvise64(fd: c_int, offset: off_t, length: off_t, advice: c_int) -> c_int {
    if file(fd).is_some() {
        return 0;
    }
    next!(posix_fadvise64(fd => c_int, offset => off_t, length => off_t, advice => c_int) -> c_int)
});
#[cfg(target_os = "linux")]
export!(fallocate | fallocate64(fd: c_int, mode: c_int, offset: off_t, length: off_t) -> c_int {
    if file(fd).is_some() {
        return fail(libc::ENOTSUP);
    }
    next!(fallocate64(fd => c_int, mode => c_int, offset => off_t, length => off_t) -> c_int)
});
#[cfg(target_os = "linux")]
export!(posix_fallocate | posix_fallocate64(fd: c_int, offset: off_t, length: off_t) -> c_int {
    if file(fd).is_some() {
        // Returned rather than stored in errno.
        return libc::ENOTSUP;
    }
    next!(posix_fallocate64(fd => c_int, offset => off_t, length => off_t) -> c_int)
});
#[cfg(target_os = "linux")]
export!(ioctl(fd: c_int, command: c_ulong, argument: c_long) -> c_int {
    if file(fd).is_some() {
        return fail(libc::ENOTTY);
    }
    next!(ioctl(fd => c_int, command => c_ulong, argument => c_long) -> c_int)
});

export!(poll(fds: *mut libc::pollfd, count: libc::nfds_t, timeout: c_int) -> c_int {
    let entries = if count == 0 { &mut [][..] } else { slice::from_raw_parts_mut(fds, count as usize) };
    if !entries.iter().any(|entry| file(entry.fd).is_some()) {
        return next!(poll(fds => *mut libc::pollfd, count => libc::nfds_t, timeout => c_int) -> c_int);
    }
    // Regular files are always ready, so sample the others without waiting.
    let mut rest: Vec<libc::pollfd> = entries.to_vec();
    for entry in &mut rest {
        if file(entry.fd).is_some() {
            entry.fd = -1;
        }
    }
    let others = rest.as_mut_ptr();
    let result = next!(poll(others => *mut libc::pollfd, count => libc::nfds_t, 0 => c_int) -> c_int);
    if result < 0 {
        return result;
    }
    let mut ready = 0;
    for (entry, sampled) in entries.iter_mut().zip(rest) {
        entry.revents = if sampled.fd < 0 && entry.fd >= 0 {
            entry.events & (libc::POLLIN | libc::POLLOUT | libc::POLLRDNORM | libc::POLLWRNORM)
        } else {
            sampled.revents
        };
        ready += c_int::from(entry.revents != 0);
    }
    ready
});
