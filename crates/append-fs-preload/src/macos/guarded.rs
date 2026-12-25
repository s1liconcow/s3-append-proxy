//! Descriptors that only their owner may close. The system's SQLite opens its
//! databases this way. A managed descriptor gets no guard.

use crate::{files::*, macos::files::open_with, mode, native, state::*};
use libc::{c_char, c_int, c_uint, c_void, iovec, mode_t, off_t, size_t, ssize_t};

type Guard = *const u64;

/// The system's own functions.
pub mod original {
    use super::*;

    extern "C" {
        pub fn guarded_open_np(
            path: *const c_char,
            guard: Guard,
            guard_flags: c_uint,
            flags: c_int,
            ...
        ) -> c_int;
        pub fn guarded_open_dprotected_np(
            path: *const c_char,
            guard: Guard,
            guard_flags: c_uint,
            flags: c_int,
            class: c_int,
            class_flags: c_int,
            ...
        ) -> c_int;
        pub fn guarded_close_np(fd: c_int, guard: Guard) -> c_int;
        pub fn guarded_write_np(
            fd: c_int,
            guard: Guard,
            buffer: *const c_void,
            count: size_t,
        ) -> ssize_t;
        pub fn guarded_pwrite_np(
            fd: c_int,
            guard: Guard,
            buffer: *const c_void,
            count: size_t,
            offset: off_t,
        ) -> ssize_t;
        pub fn guarded_writev_np(
            fd: c_int,
            guard: Guard,
            parts: *const iovec,
            count: c_int,
        ) -> ssize_t;
        pub fn change_fdguard_np(
            fd: c_int,
            guard: Guard,
            guard_flags: c_uint,
            new: Guard,
            new_flags: c_uint,
            fd_flags: *mut c_int,
        ) -> c_int;
    }
}

pub unsafe extern "C" fn guarded_open_np(
    path: *const c_char,
    guard: Guard,
    guard_flags: c_uint,
    flags: c_int,
    mut rest: ...
) -> c_int {
    let mode: mode_t = mode!(flags, rest);
    open_with(libc::AT_FDCWD, path, flags, mode, |_fd, path| {
        original::guarded_open_np(path, guard, guard_flags, flags, c_uint::from(mode))
    })
}

pub unsafe extern "C" fn guarded_open_dprotected_np(
    path: *const c_char,
    guard: Guard,
    guard_flags: c_uint,
    flags: c_int,
    class: c_int,
    class_flags: c_int,
    mut rest: ...
) -> c_int {
    let mode: mode_t = mode!(flags, rest);
    open_with(libc::AT_FDCWD, path, flags, mode, |_fd, path| {
        let mode = c_uint::from(mode);
        original::guarded_open_dprotected_np(
            path,
            guard,
            guard_flags,
            flags,
            class,
            class_flags,
            mode,
        )
    })
}

pub unsafe extern "C" fn guarded_close_np(fd: c_int, guard: Guard) -> c_int {
    if file(fd).is_some() {
        return close(fd);
    }
    original::guarded_close_np(fd, guard)
}

pub unsafe extern "C" fn guarded_write_np(
    fd: c_int,
    guard: Guard,
    buffer: *const c_void,
    count: size_t,
) -> ssize_t {
    if file(fd).is_some() {
        return write(fd, buffer, count);
    }
    original::guarded_write_np(fd, guard, buffer, count)
}

pub unsafe extern "C" fn guarded_pwrite_np(
    fd: c_int,
    guard: Guard,
    buffer: *const c_void,
    count: size_t,
    offset: off_t,
) -> ssize_t {
    if file(fd).is_some() {
        return pwrite(fd, buffer, count, offset);
    }
    original::guarded_pwrite_np(fd, guard, buffer, count, offset)
}

pub unsafe extern "C" fn guarded_writev_np(
    fd: c_int,
    guard: Guard,
    parts: *const iovec,
    count: c_int,
) -> ssize_t {
    if file(fd).is_some() {
        return writev(fd, parts, count);
    }
    original::guarded_writev_np(fd, guard, parts, count)
}

pub unsafe extern "C" fn change_fdguard_np(
    fd: c_int,
    guard: Guard,
    guard_flags: c_uint,
    new: Guard,
    new_flags: c_uint,
    fd_flags: *mut c_int,
) -> c_int {
    if file(fd).is_none() {
        return original::change_fdguard_np(fd, guard, guard_flags, new, new_flags, fd_flags);
    }
    if !fd_flags.is_null() {
        *fd_flags = native::descriptor_flags(fd);
    }
    0
}
