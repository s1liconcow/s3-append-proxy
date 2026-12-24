//! What differs between Linux and macOS, and calls that must bypass the
//! preload library.
//!
//! That library links this crate and replaces `read`, `close` and others in the
//! whole process. On Linux that includes this crate, so these functions enter
//! the kernel themselves. macOS never redirects calls made from the library
//! that asks for the replacement, and supports no other way into its kernel.

// The functions need what the system calls need.
#![allow(clippy::missing_safety_doc)]

use crate::Errno;
use libc::{c_int, msghdr};
use std::{io, os::fd::RawFd, sync::OnceLock};

/// `O_PATH`, or on macOS the flag that opens a directory only to search it.
#[cfg(not(target_os = "macos"))]
pub const O_PATH: c_int = libc::O_PATH;
#[cfg(target_os = "macos")]
pub const O_PATH: c_int = libc::O_EXEC;

pub fn last_error() -> Errno {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

/// The library's own descriptors start here to stay clear of the numbers that
/// shells and daemons reuse. macOS lets processes have only 256 by default.
pub fn floor() -> RawFd {
    static FLOOR: OnceLock<RawFd> = OnceLock::new();
    *FLOOR.get_or_init(|| {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: the pointer is valid for the call.
        let known = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0;
        match limit.rlim_cur {
            few @ 0..764 if known => (few as RawFd - 64).max(few as RawFd / 2),
            _ => 700,
        }
    })
}

#[cfg(not(target_os = "macos"))]
mod os {
    use super::*;
    use libc::{c_void, off_t};

    pub unsafe fn close(fd: RawFd) {
        libc::syscall(libc::SYS_close, fd);
    }

    pub unsafe fn read(fd: RawFd, into: *mut c_void, count: usize) -> isize {
        libc::syscall(libc::SYS_read, fd, into, count) as isize
    }

    pub unsafe fn sendmsg(fd: RawFd, message: &msghdr) -> isize {
        libc::syscall(libc::SYS_sendmsg, fd, message, libc::MSG_NOSIGNAL) as isize
    }

    pub unsafe fn recvmsg(fd: RawFd, message: &mut msghdr) -> isize {
        libc::syscall(libc::SYS_recvmsg, fd, message, libc::MSG_CMSG_CLOEXEC) as isize
    }

    pub unsafe fn fcntl(fd: RawFd, command: c_int, argument: usize) -> c_int {
        libc::syscall(libc::SYS_fcntl, fd, command, argument) as c_int
    }

    pub unsafe fn mmap(
        address: *mut c_void,
        length: usize,
        protection: c_int,
        flags: c_int,
        fd: c_int,
        offset: off_t,
    ) -> *mut c_void {
        libc::syscall(
            libc::SYS_mmap,
            address,
            length,
            protection,
            flags,
            fd,
            offset,
        ) as *mut c_void
    }

    pub unsafe fn poll(entry: &mut libc::pollfd) -> c_int {
        let now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        libc::syscall(libc::SYS_ppoll, entry, 1, &now, 0, 0) as c_int
    }

    pub unsafe fn stream_socket() -> RawFd {
        libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0)
    }

    /// The pipe behind either end, by its inode number.
    pub fn anchor(fd: RawFd) -> Option<u64> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        #[cfg(target_arch = "x86_64")]
        let result = unsafe { libc::syscall(libc::SYS_fstat, fd, stat.as_mut_ptr()) };
        #[cfg(not(target_arch = "x86_64"))]
        let result = unsafe {
            libc::syscall(
                libc::SYS_newfstatat,
                fd,
                c"".as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_EMPTY_PATH,
            )
        };
        if result != 0 {
            return None;
        }
        // SAFETY: the kernel filled it in.
        let stat = unsafe { stat.assume_init() };
        (stat.st_mode & libc::S_IFMT == libc::S_IFIFO).then_some(stat.st_ino)
    }
}

#[cfg(target_os = "macos")]
mod os {
    use super::*;
    pub use libc::{mmap, read};

    pub unsafe fn close(fd: RawFd) {
        libc::close(fd);
    }

    // The socket has SO_NOSIGPIPE, since older versions know no such flag here.
    pub unsafe fn sendmsg(fd: RawFd, message: &msghdr) -> isize {
        libc::sendmsg(fd, message, 0)
    }

    /// Mark received descriptors close-on-exec, as Linux does by itself.
    pub unsafe fn recvmsg(fd: RawFd, message: &mut msghdr) -> isize {
        let count = libc::recvmsg(fd, message, 0);
        if count >= 0 {
            if let Some(passed) = passed(message) {
                libc::fcntl(passed, libc::F_SETFD, libc::FD_CLOEXEC);
            }
        }
        count
    }

    pub unsafe fn fcntl(fd: RawFd, command: c_int, argument: usize) -> c_int {
        libc::fcntl(fd, command, argument)
    }

    pub unsafe fn poll(entry: &mut libc::pollfd) -> c_int {
        libc::poll(entry, 1, 0)
    }

    pub unsafe fn stream_socket() -> RawFd {
        let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0);
        if fd >= 0 {
            let yes: c_int = 1;
            libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                std::ptr::from_ref(&yes).cast(),
                size_of::<c_int>() as u32,
            );
        }
        fd
    }

    /// `struct pipe_fdinfo` of `<sys/proc_info.h>`, up to the part used here.
    #[repr(C)]
    struct PipeInfo {
        open_flags: u32,
        status: u32,
        offset: i64,
        kind: i32,
        guard_flags: u32,
        stat: [u64; 17],
        handle: u64,
        peer: u64,
        pipe_status: i32,
        reserved: i32,
    }

    /// The pipe that a read end belongs to. Pipes have no inode numbers here,
    /// but the kernel tells ends apart. The one named is the gateway's, which
    /// it keeps until it has forgotten the handle.
    pub fn anchor(fd: RawFd) -> Option<u64> {
        const PIPE_INFO: c_int = 6;
        let mut info = std::mem::MaybeUninit::<PipeInfo>::uninit();
        let size = size_of::<PipeInfo>() as c_int;
        // SAFETY: the buffer has the size given.
        let filled = unsafe {
            libc::proc_pidfdinfo(
                libc::getpid(),
                fd,
                PIPE_INFO,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        // SAFETY: the kernel filled all of it in.
        // The top bit marks handles that no descriptor stands for.
        (filled == size).then(|| unsafe { info.assume_init() }.peer & !(1 << 63))
    }
}

pub use os::*;

/// The descriptor that came with a message.
///
/// # Safety
/// `recvmsg` must have filled in the message, and its buffer must be valid.
pub unsafe fn passed(message: &msghdr) -> Option<RawFd> {
    let first = libc::CMSG_FIRSTHDR(message);
    (!first.is_null()
        && (*first).cmsg_level == libc::SOL_SOCKET
        && (*first).cmsg_type == libc::SCM_RIGHTS)
        .then(|| std::ptr::read_unaligned(libc::CMSG_DATA(first).cast::<RawFd>()))
}

/// Raise the limit on open files as far as the system allows. A gateway needs
/// one for each file that a client has open.
pub fn raise_file_limit() -> io::Result<u64> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the pointers are valid for the calls.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
            return Err(io::Error::last_os_error());
        }
        // macOS reports no limit but refuses more than its `OPEN_MAX`, unless
        // the administrator raised that.
        let highest = if cfg!(target_os = "macos") {
            limit.rlim_max.min(10_240)
        } else {
            limit.rlim_max
        };
        if limit.rlim_cur < highest {
            limit.rlim_cur = highest;
            if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(limit.rlim_cur)
}
