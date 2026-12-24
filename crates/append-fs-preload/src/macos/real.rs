//! The original functions, under the names that `next!` uses on Linux. Calls
//! from this library are never redirected to it.

use libc::{c_char, c_int, c_uint, c_ulong, c_void, mode_t, pid_t};

pub use libc::{
    chdir, close, dup, dup2, execve, faccessat, fchdir, fchmod, fchmodat, fchown, fchownat, flock,
    fsync, ftruncate as ftruncate64, getcwd, lockf as lockf64, lseek as lseek64, mkdirat, mkfifo,
    mknod, poll, pread as pread64, preadv as preadv64, pwrite as pwrite64, pwritev as pwritev64,
    read, readlinkat, readv, realpath, symlinkat, truncate as truncate64, unlinkat, write, writev,
};

type Strings = *const *const c_char;

extern "C" {
    pub fn fdatasync(fd: c_int) -> c_int;
    pub fn posix_spawn(
        pid: *mut pid_t,
        path: *const c_char,
        actions: *const c_void,
        attributes: *const c_void,
        argv: Strings,
        envp: Strings,
    ) -> c_int;
}

// Variable arguments are passed on the stack here, unlike fixed ones.

pub unsafe extern "C" fn openat(
    dirfd: c_int,
    path: *const c_char,
    flags: c_int,
    mode: mode_t,
) -> c_int {
    libc::openat(dirfd, path, flags, c_uint::from(mode))
}

pub unsafe extern "C" fn fcntl(fd: c_int, command: c_int, argument: c_ulong) -> c_int {
    libc::fcntl(fd, command, argument)
}

pub unsafe extern "C" fn ioctl(fd: c_int, command: c_ulong, argument: c_ulong) -> c_int {
    libc::ioctl(fd, command, argument)
}
