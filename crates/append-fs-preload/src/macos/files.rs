//! Calls on open files that differ from those of Linux.

use crate::{files::*, macos::real, next, paths::dir_path, state::*};
use libc::{c_char, c_int, c_ulong, c_void, mode_t, off_t};
use s3afs::{protocol::Kind, sys};

const RESOLVE_NO_SYMLINKS: u64 = 4;
const RESOLVE_BENEATH: u64 = 8;

// Newer than the `libc` crate.
const O_RESOLVE_BENEATH: c_int = 0x1000;
const ENOTCAPABLE: c_int = 107;

/// `native` opens a path that is not managed.
pub unsafe fn open_with(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
    mode: mode_t,
    native: impl FnOnce(c_int, *const c_char) -> c_int,
) -> c_int {
    let (mut wanted, mut resolve) = (flags, 0);
    if flags & libc::O_SYMLINK != 0 {
        wanted |= sys::O_PATH | libc::O_NOFOLLOW;
    }
    if flags & libc::O_NOFOLLOW_ANY != 0 {
        resolve |= RESOLVE_NO_SYMLINKS;
    }
    if flags & O_RESOLVE_BENEATH != 0 {
        resolve |= RESOLVE_BENEATH;
    }
    if resolve & RESOLVE_BENEATH != 0
        && !path.is_null()
        && *path == b'/' as c_char
        && file(dirfd).is_some()
    {
        return fail(ENOTCAPABLE);
    }
    let fd = match open_resolved(dirfd, path, wanted, mode, resolve) {
        Ok(Ok(fd)) => fd,
        Ok(Err(libc::EXDEV)) if resolve & RESOLVE_BENEATH != 0 => return fail(ENOTCAPABLE),
        Ok(Err(code)) => return fail(code),
        Err(Some(_)) if resolve & RESOLVE_BENEATH != 0 => return fail(ENOTCAPABLE),
        Err(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            let fd = native(dirfd, path);
            // The number may have been managed and closed behind our back.
            forget(fd);
            return fd;
        }
    };
    let lock = match flags & (libc::O_SHLOCK | libc::O_EXLOCK) {
        0 => return fd,
        libc::O_SHLOCK => libc::LOCK_SH,
        _ => libc::LOCK_EX,
    };
    let now = flags & libc::O_NONBLOCK != 0;
    if flock(fd, lock | if now { libc::LOCK_NB } else { 0 }) != 0 {
        let code = errno();
        close(fd);
        return fail(code);
    }
    fd
}

unsafe fn open_plain(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_with(dirfd, path, flags, mode, |dirfd, path| {
        real::openat(dirfd, path, flags, mode)
    })
}

/// The mode is only there if a file may be created.
#[macro_export]
macro_rules! mode {
    ($flags:expr, $rest:expr) => {
        if $flags & libc::O_CREAT != 0 {
            $rest.next_arg::<libc::c_uint>() as libc::mode_t
        } else {
            0
        }
    };
}

pub unsafe extern "C" fn open(path: *const c_char, flags: c_int, mut rest: ...) -> c_int {
    open_plain(libc::AT_FDCWD, path, flags, mode!(flags, rest))
}

pub unsafe extern "C" fn openat(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
    mut rest: ...
) -> c_int {
    open_plain(dirfd, path, flags, mode!(flags, rest))
}

pub unsafe extern "C" fn fcntl(fd: c_int, command: c_int, mut rest: ...) -> c_int {
    // The system's own function reads this too, whether or not it was given.
    let argument = rest.next_arg::<c_ulong>();
    if let Some(file) = file(fd) {
        return crate::files::control(file, fd, command, argument);
    }
    let result = real::fcntl(fd, command, argument);
    if matches!(command, libc::F_DUPFD | libc::F_DUPFD_CLOEXEC) {
        copied(None, result);
    }
    result
}

/// Commands that Linux does not have.
pub unsafe fn control(file: &File, command: c_int, argument: c_ulong) -> c_int {
    match command {
        libc::F_FULLFSYNC | libc::F_BARRIERFSYNC => sync(file),
        libc::F_GETPATH | libc::F_GETPATH_NOFIRMLINK if file.kind == Kind::Dir => {
            let path = config()
                .ok_or(libc::EIO)
                .and_then(|config| dir_path(config, file.handle));
            match path {
                Ok(path) if path.len() < libc::PATH_MAX as usize => {
                    let into = argument as *mut u8;
                    into.copy_from_nonoverlapping(path.as_ptr(), path.len());
                    *into.add(path.len()) = 0;
                    0
                }
                Ok(_) => fail(libc::ENAMETOOLONG),
                Err(code) => fail(code),
            }
        }
        // Advice about caches that these files do not go through.
        libc::F_NOCACHE | libc::F_RDAHEAD | libc::F_RDADVISE => 0,
        libc::F_GETPATH | libc::F_GETPATH_NOFIRMLINK | libc::F_PREALLOCATE => fail(libc::ENOTSUP),
        _ => fail(libc::EINVAL),
    }
}

pub unsafe extern "C" fn ioctl(fd: c_int, command: c_ulong, mut rest: ...) -> c_int {
    let argument = rest.next_arg::<c_ulong>();
    if file(fd).is_some() {
        return fail(libc::ENOTTY);
    }
    real::ioctl(fd, command, argument)
}

pub unsafe extern "C" fn sendfile(
    input: c_int,
    out: c_int,
    offset: off_t,
    count: *mut off_t,
    headers: *mut libc::sf_hdtr,
    flags: c_int,
) -> c_int {
    if file(input).is_some() || file(out).is_some() {
        return fail(libc::ENOTSUP);
    }
    libc::sendfile(input, out, offset, count, headers, flags)
}

pub unsafe extern "C" fn lseek(fd: c_int, offset: off_t, whence: c_int) -> off_t {
    match file(fd) {
        Some(file) if file.kind == Kind::Dir => super::dirs::seek(&file, offset, whence),
        Some(file) => seek(&file, offset, whence),
        None => next!(lseek64(fd => c_int, offset => off_t, whence => c_int) -> off_t),
    }
}

/// Copies share no blocks, so these fail and callers copy the data.
macro_rules! refuse {
    ($($name:ident ( $($arg:ident : $type:ty),* ) if $managed:expr;)*) => {
        $(pub unsafe extern "C" fn $name($($arg: $type),*) -> c_int {
            if $managed {
                return fail(libc::ENOTSUP);
            }
            libc::$name($($arg),*)
        })*
    };
}

unsafe fn below(dirfd: c_int, path: *const c_char) -> bool {
    matches!(route(dirfd, path), Route::Managed(_))
}

refuse! {
    clonefile(from: *const c_char, to: *const c_char, flags: u32)
        if below(libc::AT_FDCWD, from) || below(libc::AT_FDCWD, to);
    clonefileat(from_fd: c_int, from: *const c_char, to_fd: c_int, to: *const c_char, flags: u32)
        if below(from_fd, from) || below(to_fd, to);
    fclonefileat(from: c_int, to_fd: c_int, to: *const c_char, flags: u32)
        if file(from).is_some() || below(to_fd, to);
    getattrlist(path: *const c_char, list: *mut c_void, into: *mut c_void, size: usize, options: u32)
        if below(libc::AT_FDCWD, path);
    getattrlistat(dirfd: c_int, path: *const c_char, list: *mut c_void, into: *mut c_void, size: usize, options: c_ulong)
        if below(dirfd, path);
    fgetattrlist(fd: c_int, list: *mut c_void, into: *mut c_void, size: usize, options: u32)
        if file(fd).is_some();
    getattrlistbulk(fd: c_int, list: *mut c_void, into: *mut c_void, size: usize, options: u64)
        if file(fd).is_some();
    setattrlist(path: *const c_char, list: *mut c_void, from: *mut c_void, size: usize, options: u32)
        if below(libc::AT_FDCWD, path);
    setattrlistat(dirfd: c_int, path: *const c_char, list: *mut c_void, from: *mut c_void, size: usize, options: u32)
        if below(dirfd, path);
    fsetattrlist(fd: c_int, list: *mut c_void, from: *mut c_void, size: usize, options: u32)
        if file(fd).is_some();
}
