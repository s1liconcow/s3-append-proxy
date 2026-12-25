//! Attributes and namespace changes by path or descriptor.

use crate::{export, native, next, path_call, state::*};
#[cfg(target_os = "linux")]
use libc::c_void;
use libc::{c_char, c_int, c_uint, gid_t, mode_t, off_t, size_t, ssize_t, timespec, uid_t};
use s3afs::{
    fill_stat,
    protocol::{Attr, Kind, Request, Response, SetAttr, SetTime, StatFs, Target},
};
#[cfg(target_os = "linux")]
use s3afs::{BLOCK_SIZE, DEVICE};
use std::ffi::CStr;

const FDCWD: c_int = libc::AT_FDCWD;
const NOFOLLOW: c_int = libc::AT_SYMLINK_NOFOLLOW;

fn attr(outcome: Outcome) -> Result<Result<Attr, c_int>, Option<Vec<u8>>> {
    match outcome {
        Outcome::Native(path) => Err(path),
        Outcome::Failed(code) => Ok(Err(code)),
        Outcome::Reply(reply) => Ok(match reply.response {
            Response::Attr(attr) => Ok(attr),
            _ => Err(libc::EPROTO),
        }),
    }
}

/// Attributes of a managed target, which `flags` interpret as `fstatat` does.
unsafe fn lookup(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
) -> Result<Result<Attr, c_int>, Option<Vec<u8>>> {
    let empty = path.is_null() || *path == 0;
    if empty && native::empty_allowed(flags) {
        let handle = match file(dirfd) {
            Some(file) => file.handle,
            None => match cwd().filter(|_| dirfd == FDCWD) {
                Some(handle) => handle,
                None => return Err(None),
            },
        };
        return Ok(stat_handle(handle));
    }
    let follow = flags & NOFOLLOW == 0;
    attr(request(dirfd, path, |at| Request::Stat {
        target: Target::Path(at, follow),
    }))
}

fn stat_handle(handle: u64) -> Result<Attr, c_int> {
    let request = Request::Stat {
        target: Target::Handle(handle),
    };
    match config().ok_or(libc::EBADF)?.call(&request)?.response {
        Response::Attr(attr) => Ok(attr),
        _ => Err(libc::EPROTO),
    }
}

pub unsafe fn stat_at(
    dirfd: c_int,
    path: *const c_char,
    out: *mut libc::stat,
    flags: c_int,
) -> c_int {
    match lookup(dirfd, path, flags) {
        Ok(Ok(attr)) => {
            fill_stat(&attr, &mut *out);
            0
        }
        Ok(Err(code)) => fail(code),
        Err(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            native::stat_at(dirfd, path, out, flags)
        }
    }
}

pub unsafe fn stat_fd(fd: c_int, out: *mut libc::stat) -> c_int {
    match file(fd) {
        Some(file) => match stat_handle(file.handle) {
            Ok(attr) => {
                fill_stat(&attr, &mut *out);
                0
            }
            Err(code) => fail(code),
        },
        None => native::stat_fd(fd, out),
    }
}

export!(stat | stat64(path: *const c_char, out: *mut libc::stat) -> c_int {
    stat_at(FDCWD, path, out, 0)
});
export!(lstat | lstat64(path: *const c_char, out: *mut libc::stat) -> c_int {
    stat_at(FDCWD, path, out, NOFOLLOW)
});
export!(fstat | fstat64(fd: c_int, out: *mut libc::stat) -> c_int {
    stat_fd(fd, out)
});
export!(fstatat | fstatat64(dirfd: c_int, path: *const c_char, out: *mut libc::stat, flags: c_int) -> c_int {
    stat_at(dirfd, path, out, flags)
});
// Entry points used by programs built against glibc before 2.33.
#[cfg(target_os = "linux")]
export!(__xstat | __xstat64(_version: c_int, path: *const c_char, out: *mut libc::stat) -> c_int {
    stat_at(FDCWD, path, out, 0)
});
#[cfg(target_os = "linux")]
export!(__lxstat | __lxstat64(_version: c_int, path: *const c_char, out: *mut libc::stat) -> c_int {
    stat_at(FDCWD, path, out, NOFOLLOW)
});
#[cfg(target_os = "linux")]
export!(__fxstat | __fxstat64(_version: c_int, fd: c_int, out: *mut libc::stat) -> c_int {
    stat_fd(fd, out)
});
#[cfg(target_os = "linux")]
export!(__fxstatat | __fxstatat64(_version: c_int, dirfd: c_int, path: *const c_char, out: *mut libc::stat, flags: c_int) -> c_int {
    stat_at(dirfd, path, out, flags)
});

#[cfg(target_os = "linux")]
export!(statx(dirfd: c_int, path: *const c_char, flags: c_int, mask: c_uint, out: *mut libc::statx) -> c_int {
    let attr = match lookup(dirfd, path, flags) {
        Ok(Ok(attr)) => attr,
        Ok(Err(code)) => return fail(code),
        Err(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            return libc::syscall(libc::SYS_statx, dirfd, path, flags, mask, out) as c_int;
        }
    };
    let mut result: libc::statx = std::mem::zeroed();
    let mut time = [attr.atime, attr.mtime, attr.ctime].map(|nanos| {
        let mut time: libc::statx_timestamp = std::mem::zeroed();
        time.tv_sec = nanos.div_euclid(1_000_000_000);
        time.tv_nsec = nanos.rem_euclid(1_000_000_000) as u32;
        time
    }).into_iter();
    result.stx_mask = libc::STATX_BASIC_STATS;
    result.stx_blksize = BLOCK_SIZE;
    result.stx_nlink = attr.nlink;
    result.stx_uid = attr.uid;
    result.stx_gid = attr.gid;
    result.stx_mode = (attr.kind.format() | attr.mode) as u16;
    result.stx_ino = attr.ino;
    result.stx_size = attr.size;
    result.stx_blocks = attr.size.div_ceil(512);
    result.stx_atime = time.next().unwrap();
    result.stx_mtime = time.next().unwrap();
    result.stx_ctime = time.next().unwrap();
    result.stx_dev_major = libc::major(DEVICE);
    result.stx_dev_minor = libc::minor(DEVICE);
    *out = result;
    0
});

unsafe fn access_at(dirfd: c_int, path: *const c_char, mode: c_int, flags: c_int) -> c_int {
    let follow = flags & NOFOLLOW == 0;
    path_call!(
        dirfd,
        path,
        |at| Request::Access {
            at,
            mask: mode as u32 & 7,
            follow
        },
        |dirfd, path| {
            next!(faccessat(dirfd => c_int, path => *const c_char, mode => c_int, flags => c_int) -> c_int)
        }
    )
}

export!(access(path: *const c_char, mode: c_int) -> c_int {
    access_at(FDCWD, path, mode, 0)
});
#[cfg(target_os = "linux")]
export!(euidaccess | eaccess(path: *const c_char, mode: c_int) -> c_int {
    access_at(FDCWD, path, mode, libc::AT_EACCESS)
});
export!(faccessat(dirfd: c_int, path: *const c_char, mode: c_int, flags: c_int) -> c_int {
    access_at(dirfd, path, mode, flags)
});

pub unsafe fn set_path(dirfd: c_int, path: *const c_char, follow: bool, set: SetAttr) -> Outcome {
    request(dirfd, path, |at| Request::SetAttr {
        target: Target::Path(at, follow),
        set,
    })
}

pub fn set_handle(handle: u64, set: SetAttr) -> c_int {
    let request = Request::SetAttr {
        target: Target::Handle(handle),
        set,
    };
    match config().expect("a managed file exists").call(&request) {
        Ok(_) => 0,
        Err(code) => fail(code),
    }
}

#[macro_export]
macro_rules! set_call {
    ($dirfd:expr, $path:expr, $follow:expr, $set:expr, |$fd:ident, $native:ident| $fallback:expr) => {
        match $crate::paths::set_path($dirfd, $path, $follow, $set) {
            $crate::state::Outcome::Reply(_) => 0,
            $crate::state::Outcome::Failed(code) => $crate::state::fail(code),
            $crate::state::Outcome::Native(path) => {
                let ($fd, $native) = $crate::state::native_target($dirfd, $path, &path);
                $fallback
            }
        }
    };
}

fn mode_change(mode: mode_t) -> SetAttr {
    SetAttr {
        mode: Some(native::bits(mode) & 0o7777),
        ..SetAttr::default()
    }
}

fn owner_change(uid: uid_t, gid: gid_t) -> SetAttr {
    SetAttr {
        uid: (uid != uid_t::MAX).then_some(uid),
        gid: (gid != gid_t::MAX).then_some(gid),
        ..SetAttr::default()
    }
}

fn size_change(size: off_t) -> SetAttr {
    SetAttr {
        size: Some(size as u64),
        ..SetAttr::default()
    }
}

export!(chmod(path: *const c_char, mode: mode_t) -> c_int {
    set_call!(FDCWD, path, true, mode_change(mode), |dirfd, path| {
        next!(fchmodat(dirfd => c_int, path => *const c_char, mode => mode_t, 0 => c_int) -> c_int)
    })
});
export!(fchmodat(dirfd: c_int, path: *const c_char, mode: mode_t, flags: c_int) -> c_int {
    set_call!(dirfd, path, flags & NOFOLLOW == 0, mode_change(mode), |dirfd, path| {
        next!(fchmodat(dirfd => c_int, path => *const c_char, mode => mode_t, flags => c_int) -> c_int)
    })
});
export!(fchmod(fd: c_int, mode: mode_t) -> c_int {
    match file(fd) {
        Some(file) => set_handle(file.handle, mode_change(mode)),
        None => next!(fchmod(fd => c_int, mode => mode_t) -> c_int),
    }
});
unsafe fn chown_at(
    dirfd: c_int,
    path: *const c_char,
    uid: uid_t,
    gid: gid_t,
    flags: c_int,
) -> c_int {
    if native::empty_allowed(flags) && *path == 0 {
        if let Some(file) = file(dirfd) {
            return set_handle(file.handle, owner_change(uid, gid));
        }
    }
    set_call!(
        dirfd,
        path,
        flags & NOFOLLOW == 0,
        owner_change(uid, gid),
        |dirfd, path| {
            next!(fchownat(dirfd => c_int, path => *const c_char, uid => uid_t, gid => gid_t, flags => c_int) -> c_int)
        }
    )
}
export!(chown(path: *const c_char, uid: uid_t, gid: gid_t) -> c_int {
    chown_at(FDCWD, path, uid, gid, 0)
});
export!(lchown(path: *const c_char, uid: uid_t, gid: gid_t) -> c_int {
    chown_at(FDCWD, path, uid, gid, NOFOLLOW)
});
export!(fchownat(dirfd: c_int, path: *const c_char, uid: uid_t, gid: gid_t, flags: c_int) -> c_int {
    chown_at(dirfd, path, uid, gid, flags)
});
export!(fchown(fd: c_int, uid: uid_t, gid: gid_t) -> c_int {
    match file(fd) {
        Some(file) => set_handle(file.handle, owner_change(uid, gid)),
        None => next!(fchown(fd => c_int, uid => uid_t, gid => gid_t) -> c_int),
    }
});
export!(truncate | truncate64(path: *const c_char, size: off_t) -> c_int {
    if size < 0 {
        return fail(libc::EINVAL);
    }
    set_call!(FDCWD, path, true, size_change(size), |_dirfd, path| {
        next!(truncate64(path => *const c_char, size => off_t) -> c_int)
    })
});
export!(ftruncate | ftruncate64(fd: c_int, size: off_t) -> c_int {
    match file(fd) {
        Some(_) if size < 0 => fail(libc::EINVAL),
        Some(file) => set_handle(file.handle, size_change(size)),
        None => next!(ftruncate64(fd => c_int, size => off_t) -> c_int),
    }
});

/// Two times as given to `utimensat`. Null means now.
unsafe fn times(times: *const timespec) -> Result<SetAttr, c_int> {
    let mut set = SetAttr {
        atime: Some(SetTime::Now),
        mtime: Some(SetTime::Now),
        ..SetAttr::default()
    };
    if times.is_null() {
        return Ok(set);
    }
    for (index, field) in [&mut set.atime, &mut set.mtime].into_iter().enumerate() {
        let time = *times.add(index);
        *field = match time.tv_nsec {
            libc::UTIME_NOW => Some(SetTime::Now),
            libc::UTIME_OMIT => None,
            nanos @ 0..1_000_000_000 => {
                let seconds = time.tv_sec.checked_mul(1_000_000_000).ok_or(libc::EINVAL)?;
                Some(SetTime::At(seconds.checked_add(nanos).ok_or(libc::EINVAL)?))
            }
            _ => return Err(libc::EINVAL),
        };
    }
    Ok(set)
}

unsafe fn set_times(
    dirfd: c_int,
    path: *const c_char,
    spec: *const timespec,
    flags: c_int,
) -> c_int {
    let set = match times(spec) {
        Ok(set) => set,
        Err(code) => return fail(code),
    };
    if path.is_null() {
        if let Some(file) = file(dirfd) {
            return set_handle(file.handle, set);
        }
        return native::set_times(dirfd, path, spec, flags);
    }
    set_call!(dirfd, path, flags & NOFOLLOW == 0, set, |dirfd, path| {
        native::set_times(dirfd, path, spec, flags)
    })
}

unsafe fn from_timeval(times: *const libc::timeval) -> Option<[timespec; 2]> {
    (!times.is_null()).then(|| {
        [0, 1].map(|index| {
            let time = *times.add(index);
            timespec {
                tv_sec: time.tv_sec,
                tv_nsec: native::micros(&time) * 1000,
            }
        })
    })
}

fn pointer(times: &Option<[timespec; 2]>) -> *const timespec {
    times
        .as_ref()
        .map_or(std::ptr::null(), |times| times.as_ptr())
}

export!(utimensat(dirfd: c_int, path: *const c_char, times: *const timespec, flags: c_int) -> c_int {
    set_times(dirfd, path, times, flags)
});
export!(futimens(fd: c_int, times: *const timespec) -> c_int {
    set_times(fd, std::ptr::null(), times, 0)
});
export!(utimes(path: *const c_char, times: *const libc::timeval) -> c_int {
    set_times(FDCWD, path, pointer(&from_timeval(times)), 0)
});
export!(lutimes(path: *const c_char, times: *const libc::timeval) -> c_int {
    set_times(FDCWD, path, pointer(&from_timeval(times)), NOFOLLOW)
});
export!(futimes(fd: c_int, times: *const libc::timeval) -> c_int {
    set_times(fd, std::ptr::null(), pointer(&from_timeval(times)), 0)
});
export!(utime(path: *const c_char, times: *const libc::utimbuf) -> c_int {
    let spec = (!times.is_null()).then(|| {
        [(*times).actime, (*times).modtime].map(|seconds| timespec { tv_sec: seconds, tv_nsec: 0 })
    });
    set_times(FDCWD, path, pointer(&spec), 0)
});

unsafe fn mkdir_at(dirfd: c_int, path: *const c_char, mode: mode_t) -> c_int {
    let masked = native::bits(mode) & !crate::process::umask_value() & 0o7777;
    path_call!(
        dirfd,
        path,
        |at| Request::Mkdir { at, mode: masked },
        |dirfd, path| {
            next!(mkdirat(dirfd => c_int, path => *const c_char, mode => mode_t) -> c_int)
        }
    )
}
export!(mkdir(path: *const c_char, mode: mode_t) -> c_int { mkdir_at(FDCWD, path, mode) });
export!(mkdirat(dirfd: c_int, path: *const c_char, mode: mode_t) -> c_int { mkdir_at(dirfd, path, mode) });

unsafe fn unlink_at(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int {
    let dir = flags & libc::AT_REMOVEDIR != 0;
    path_call!(
        dirfd,
        path,
        |at| Request::Unlink { at, dir },
        |dirfd, path| {
            next!(unlinkat(dirfd => c_int, path => *const c_char, flags => c_int) -> c_int)
        }
    )
}
export!(unlink(path: *const c_char) -> c_int { unlink_at(FDCWD, path, 0) });
export!(rmdir(path: *const c_char) -> c_int { unlink_at(FDCWD, path, libc::AT_REMOVEDIR) });
export!(unlinkat(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int { unlink_at(dirfd, path, flags) });
#[cfg(target_os = "linux")]
export!(remove(path: *const c_char) -> c_int {
    match unlink_at(FDCWD, path, 0) {
        -1 if errno() == libc::EISDIR => unlink_at(FDCWD, path, libc::AT_REMOVEDIR),
        result => result,
    }
});

/// Handle a call naming two paths, which must be on the same side.
macro_rules! pair_call {
    ($from:expr, $to:expr, |$a:ident, $b:ident| $request:expr, $fallback:expr) => {
        match (route($from.0, $from.1), route($to.0, $to.1)) {
            (Route::Managed($a), Route::Managed($b)) => {
                match config().expect("routed by it").call(&$request) {
                    Ok(reply) if matches!(reply.response, Response::Redirect(_)) => {
                        fail(libc::EXDEV)
                    }
                    Ok(_) => 0,
                    Err(code) => fail(code),
                }
            }
            (Route::Native, Route::Native) => $fallback,
            _ => fail(libc::EXDEV),
        }
    };
}

#[cfg(target_os = "linux")]
const NOREPLACE: c_uint = libc::RENAME_NOREPLACE;
#[cfg(target_os = "macos")]
const NOREPLACE: c_uint = libc::RENAME_EXCL;

pub unsafe fn rename_at(
    from: (c_int, *const c_char),
    to: (c_int, *const c_char),
    flags: c_uint,
) -> c_int {
    pair_call!(
        from,
        to,
        |a, b| {
            if flags & !NOREPLACE != 0 {
                return fail(libc::EINVAL);
            }
            Request::Rename {
                from: a,
                to: b,
                noreplace: flags != 0,
            }
        },
        native::rename(from, to, flags)
    )
}
export!(rename(from: *const c_char, to: *const c_char) -> c_int {
    rename_at((FDCWD, from), (FDCWD, to), 0)
});
export!(renameat(from_fd: c_int, from: *const c_char, to_fd: c_int, to: *const c_char) -> c_int {
    rename_at((from_fd, from), (to_fd, to), 0)
});
#[cfg(target_os = "linux")]
export!(renameat2(from_fd: c_int, from: *const c_char, to_fd: c_int, to: *const c_char, flags: c_uint) -> c_int {
    rename_at((from_fd, from), (to_fd, to), flags)
});

unsafe fn link_at(from: (c_int, *const c_char), to: (c_int, *const c_char), flags: c_int) -> c_int {
    let follow = flags & libc::AT_SYMLINK_FOLLOW != 0;
    pair_call!(
        from,
        to,
        |a, b| Request::Link {
            from: a,
            to: b,
            follow
        },
        native::link(from, to, flags)
    )
}
export!(link(from: *const c_char, to: *const c_char) -> c_int {
    // macOS links to what a symlink names, and Linux to the symlink itself.
    let flags = if cfg!(target_os = "macos") { libc::AT_SYMLINK_FOLLOW } else { 0 };
    link_at((FDCWD, from), (FDCWD, to), flags)
});
export!(linkat(from_fd: c_int, from: *const c_char, to_fd: c_int, to: *const c_char, flags: c_int) -> c_int {
    link_at((from_fd, from), (to_fd, to), flags)
});

unsafe fn symlink_at(target: *const c_char, dirfd: c_int, path: *const c_char) -> c_int {
    let text = CStr::from_ptr(target).to_bytes();
    path_call!(
        dirfd,
        path,
        |at| Request::Symlink {
            target: text.to_vec(),
            at
        },
        |dirfd, path| {
            next!(symlinkat(target => *const c_char, dirfd => c_int, path => *const c_char) -> c_int)
        }
    )
}
export!(symlink(target: *const c_char, path: *const c_char) -> c_int {
    symlink_at(target, FDCWD, path)
});
export!(symlinkat(target: *const c_char, dirfd: c_int, path: *const c_char) -> c_int {
    symlink_at(target, dirfd, path)
});

unsafe fn readlink_at(
    dirfd: c_int,
    path: *const c_char,
    into: *mut c_char,
    size: size_t,
) -> ssize_t {
    match request(dirfd, path, |at| Request::ReadLink { at }) {
        Outcome::Reply(reply) => match reply.response {
            Response::Path(target) => {
                let count = target.len().min(size);
                into.copy_from_nonoverlapping(target.as_ptr().cast(), count);
                count as ssize_t
            }
            _ => fail::<i64>(libc::EPROTO) as ssize_t,
        },
        Outcome::Failed(code) => fail::<i64>(code) as ssize_t,
        Outcome::Native(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            next!(readlinkat(dirfd => c_int, path => *const c_char, into => *mut c_char, size => size_t) -> ssize_t)
        }
    }
}
export!(readlink(path: *const c_char, into: *mut c_char, size: size_t) -> ssize_t {
    readlink_at(FDCWD, path, into, size)
});
export!(readlinkat(dirfd: c_int, path: *const c_char, into: *mut c_char, size: size_t) -> ssize_t {
    readlink_at(dirfd, path, into, size)
});
#[cfg(target_os = "linux")]
export!(__readlink_chk(path: *const c_char, into: *mut c_char, size: size_t, _limit: size_t) -> ssize_t {
    readlink_at(FDCWD, path, into, size)
});
#[cfg(target_os = "linux")]
export!(__readlinkat_chk(dirfd: c_int, path: *const c_char, into: *mut c_char, size: size_t, _limit: size_t) -> ssize_t {
    readlink_at(dirfd, path, into, size)
});

export!(mknod(path: *const c_char, mode: mode_t, device: libc::dev_t) -> c_int {
    match route(FDCWD, path) {
        Route::Managed(_) => fail(libc::ENOTSUP),
        Route::Native => next!(mknod(path => *const c_char, mode => mode_t, device => libc::dev_t) -> c_int),
    }
});
#[cfg(target_os = "linux")]
export!(mknodat(dirfd: c_int, path: *const c_char, mode: mode_t, device: libc::dev_t) -> c_int {
    match route(dirfd, path) {
        Route::Managed(_) => fail(libc::ENOTSUP),
        Route::Native => next!(mknodat(dirfd => c_int, path => *const c_char, mode => mode_t, device => libc::dev_t) -> c_int),
    }
});
export!(mkfifo(path: *const c_char, mode: mode_t) -> c_int {
    match route(FDCWD, path) {
        Route::Managed(_) => fail(libc::ENOTSUP),
        Route::Native => next!(mkfifo(path => *const c_char, mode => mode_t) -> c_int),
    }
});

/// `None` if the target is not managed.
pub unsafe fn usage(path: *const c_char, fd: c_int) -> Option<Result<StatFs, c_int>> {
    if path.is_null() {
        file(fd)?;
    } else {
        match lookup(FDCWD, path, 0) {
            Ok(Ok(_)) => {}
            Ok(Err(code)) => return Some(Err(code)),
            Err(_) => return None,
        }
    }
    let reply = config()?.call(&Request::StatFs);
    Some(reply.and_then(|reply| match reply.response {
        Response::StatFs(usage) => Ok(usage),
        _ => Err(libc::EPROTO),
    }))
}

#[cfg(target_os = "linux")]
unsafe fn fill_statfs(usage: Result<StatFs, c_int>, out: *mut libc::statfs) -> c_int {
    let usage = match usage {
        Ok(usage) => usage,
        Err(code) => return fail(code),
    };
    let mut result: libc::statfs = std::mem::zeroed();
    // The type that a FUSE mount reports.
    result.f_type = 0x6573_5546;
    result.f_bsize = 4096;
    result.f_frsize = 4096;
    result.f_blocks = usage.capacity / 4096;
    result.f_bfree = usage.capacity.saturating_sub(usage.used) / 4096;
    result.f_bavail = result.f_bfree;
    result.f_files = usage.max_inodes;
    result.f_ffree = usage.max_inodes.saturating_sub(usage.inodes);
    result.f_namelen = 255;
    *out = result;
    0
}

#[cfg(target_os = "linux")]
unsafe fn fill_statvfs(usage: Result<StatFs, c_int>, out: *mut libc::statvfs) -> c_int {
    let usage = match usage {
        Ok(usage) => usage,
        Err(code) => return fail(code),
    };
    let mut result: libc::statvfs = std::mem::zeroed();
    result.f_bsize = 4096;
    result.f_frsize = 4096;
    result.f_blocks = usage.capacity / 4096;
    result.f_bfree = usage.capacity.saturating_sub(usage.used) / 4096;
    result.f_bavail = result.f_bfree;
    result.f_files = usage.max_inodes;
    result.f_ffree = usage.max_inodes.saturating_sub(usage.inodes);
    result.f_favail = result.f_ffree;
    result.f_fsid = DEVICE;
    result.f_namemax = 255;
    *out = result;
    0
}

#[cfg(target_os = "linux")]
export!(statfs | statfs64(path: *const c_char, out: *mut libc::statfs) -> c_int {
    match usage(path, -1) {
        Some(usage) => fill_statfs(usage, out),
        None => next!(statfs64(path => *const c_char, out => *mut libc::statfs) -> c_int),
    }
});
#[cfg(target_os = "linux")]
export!(fstatfs | fstatfs64(fd: c_int, out: *mut libc::statfs) -> c_int {
    match usage(std::ptr::null(), fd) {
        Some(usage) => fill_statfs(usage, out),
        None => next!(fstatfs64(fd => c_int, out => *mut libc::statfs) -> c_int),
    }
});
#[cfg(target_os = "linux")]
export!(statvfs | statvfs64(path: *const c_char, out: *mut libc::statvfs) -> c_int {
    match usage(path, -1) {
        Some(usage) => fill_statvfs(usage, out),
        None => next!(statvfs64(path => *const c_char, out => *mut libc::statvfs) -> c_int),
    }
});
#[cfg(target_os = "linux")]
export!(fstatvfs | fstatvfs64(fd: c_int, out: *mut libc::statvfs) -> c_int {
    match usage(std::ptr::null(), fd) {
        Some(usage) => fill_statvfs(usage, out),
        None => next!(fstatvfs64(fd => c_int, out => *mut libc::statvfs) -> c_int),
    }
});

/// Volumes have no extended attributes. Say so rather than touching a local
/// file with the same path.
#[cfg(target_os = "linux")]
macro_rules! xattr {
    ($($name:ident ( $target:ident : $kind:ty $(, $arg:ident : $type:ty)* ) -> $result:ty = $managed:expr;)*) => {
        $(export!($name($target: $kind $(, $arg: $type)*) -> $result {
            if $managed {
                return fail::<i64>(libc::ENOTSUP) as $result;
            }
            next!($name($target => $kind $(, $arg => $type)*) -> $result)
        });)*
    };
}

pub unsafe fn managed(path: *const c_char) -> bool {
    matches!(route(FDCWD, path), Route::Managed(_))
}

#[cfg(target_os = "linux")]
xattr! {
    getxattr(path: *const c_char, name: *const c_char, value: *mut c_void, size: size_t) -> ssize_t = managed(path);
    lgetxattr(path: *const c_char, name: *const c_char, value: *mut c_void, size: size_t) -> ssize_t = managed(path);
    fgetxattr(fd: c_int, name: *const c_char, value: *mut c_void, size: size_t) -> ssize_t = file(fd).is_some();
    listxattr(path: *const c_char, list: *mut c_char, size: size_t) -> ssize_t = managed(path);
    llistxattr(path: *const c_char, list: *mut c_char, size: size_t) -> ssize_t = managed(path);
    flistxattr(fd: c_int, list: *mut c_char, size: size_t) -> ssize_t = file(fd).is_some();
    setxattr(path: *const c_char, name: *const c_char, value: *const c_void, size: size_t, flags: c_int) -> c_int = managed(path);
    lsetxattr(path: *const c_char, name: *const c_char, value: *const c_void, size: size_t, flags: c_int) -> c_int = managed(path);
    fsetxattr(fd: c_int, name: *const c_char, value: *const c_void, size: size_t, flags: c_int) -> c_int = file(fd).is_some();
    removexattr(path: *const c_char, name: *const c_char) -> c_int = managed(path);
    lremovexattr(path: *const c_char, name: *const c_char) -> c_int = managed(path);
    fremovexattr(fd: c_int, name: *const c_char) -> c_int = file(fd).is_some();
}

/// Resolve a managed path to one without symlinks, for `realpath`.
pub unsafe fn canonical(path: *const c_char) -> Result<Result<Vec<u8>, c_int>, Option<Vec<u8>>> {
    let attr = match lookup(FDCWD, path, 0) {
        Ok(Ok(attr)) => attr,
        Ok(Err(code)) => return Ok(Err(code)),
        Err(redirected) => return Err(redirected),
    };
    let config = config().expect("routed by it");
    let mut text = CStr::from_ptr(path).to_bytes().to_vec();
    let mut suffix = Vec::new();
    // Peel symlinks off the end until the path names the file itself.
    for _ in 0..40 {
        while text.len() > 1 && text.ends_with(b"/") {
            text.pop();
        }
        if attr.kind == Kind::Dir {
            break;
        }
        let mut link = text.clone();
        link.push(0);
        let mut target = vec![0u8; 4096];
        let count = readlink_at(
            FDCWD,
            link.as_ptr().cast(),
            target.as_mut_ptr().cast(),
            4096,
        );
        let cut = text.iter().rposition(|byte| *byte == b'/');
        if count < 0 {
            suffix = text[cut.map_or(0, |cut| cut + 1)..].to_vec();
            text.truncate(cut.unwrap_or(0));
            if text.is_empty() {
                text = if cut.is_some() {
                    b"/".to_vec()
                } else {
                    b".".to_vec()
                };
            }
            break;
        }
        target.truncate(count as usize);
        if target.first() == Some(&b'/') {
            text = target;
        } else {
            text.truncate(cut.map_or(0, |cut| cut + 1));
            text.extend_from_slice(&target);
        }
    }
    text.push(0);
    let flags = s3afs::sys::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC;
    let fd = match crate::files::open_managed(FDCWD, text.as_ptr().cast(), flags, 0) {
        Ok(Ok(fd)) => fd,
        Ok(Err(code)) => return Ok(Err(code)),
        // The last symlink led out of the volume and nothing led back.
        Err(_) => return Err(None),
    };
    let handle = file(fd).map(|file| file.handle);
    let path = handle
        .ok_or(libc::EIO)
        .and_then(|handle| dir_path(config, handle));
    crate::files::close(fd);
    Ok(path.map(|mut path| {
        if !suffix.is_empty() {
            path.push(b'/');
            path.extend_from_slice(&suffix);
        }
        path
    }))
}

/// The absolute path of an open managed directory.
pub fn dir_path(config: &Config, handle: u64) -> Result<Vec<u8>, c_int> {
    match config.call(&Request::DirPath { handle })?.response {
        Response::Path(inner) => {
            let mut path = config.root();
            if inner != b"/" {
                path.extend_from_slice(&inner);
            }
            Ok(path)
        }
        _ => Err(libc::EPROTO),
    }
}
