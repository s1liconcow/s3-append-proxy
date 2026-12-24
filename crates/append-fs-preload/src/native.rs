//! Calls that reach the system without passing through this library.

use libc::{c_char, c_int, c_uint, timespec};

pub type Place = (c_int, *const c_char);

#[cfg(target_os = "linux")]
mod os {
    use super::*;
    use libc::mode_t;
    use std::{ffi::CStr, ptr};

    pub use libc::__errno_location as errno_location;

    /// Whether an empty path stands for the descriptor given with it.
    pub fn empty_allowed(flags: c_int) -> bool {
        flags & libc::AT_EMPTY_PATH != 0
    }

    pub fn micros(time: &libc::timeval) -> i64 {
        time.tv_usec
    }

    pub fn bits(mode: mode_t) -> u32 {
        mode
    }

    pub unsafe fn umask(mask: mode_t) -> mode_t {
        libc::syscall(libc::SYS_umask, mask) as mode_t
    }

    pub unsafe fn stat_at(
        dirfd: c_int,
        path: *const c_char,
        out: *mut libc::stat,
        flags: c_int,
    ) -> c_int {
        libc::syscall(libc::SYS_newfstatat, dirfd, path, out, flags) as c_int
    }

    pub unsafe fn stat_fd(fd: c_int, out: *mut libc::stat) -> c_int {
        stat_at(fd, c"".as_ptr(), out, libc::AT_EMPTY_PATH)
    }

    /// With a null path, this changes the open file.
    pub unsafe fn set_times(
        dirfd: c_int,
        path: *const c_char,
        times: *const timespec,
        flags: c_int,
    ) -> c_int {
        libc::syscall(libc::SYS_utimensat, dirfd, path, times, flags) as c_int
    }

    pub unsafe fn rename(from: Place, to: Place, flags: c_uint) -> c_int {
        libc::syscall(libc::SYS_renameat2, from.0, from.1, to.0, to.1, flags) as c_int
    }

    pub unsafe fn link(from: Place, to: Place, flags: c_int) -> c_int {
        libc::syscall(libc::SYS_linkat, from.0, from.1, to.0, to.1, flags) as c_int
    }

    pub unsafe fn cwd() -> Option<Vec<u8>> {
        let mut buffer = [0u8; 4096];
        let count = libc::syscall(libc::SYS_getcwd, buffer.as_mut_ptr(), buffer.len());
        (count > 0).then(|| buffer[..count as usize - 1].to_vec())
    }

    /// The path of an open directory.
    pub unsafe fn dir(fd: c_int) -> Option<Vec<u8>> {
        let link = format!("/proc/self/fd/{fd}\0");
        let mut buffer = [0u8; 4096];
        let count = libc::syscall(
            libc::SYS_readlinkat,
            libc::AT_FDCWD,
            link.as_ptr(),
            buffer.as_mut_ptr(),
            buffer.len(),
        );
        (count > 0).then(|| buffer[..count as usize].to_vec())
    }

    /// Descriptors that are open now.
    pub unsafe fn descriptors() -> Vec<c_int> {
        let mut found = Vec::new();
        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
        let dir = libc::syscall(
            libc::SYS_openat,
            libc::AT_FDCWD,
            c"/proc/self/fd".as_ptr(),
            flags,
        ) as c_int;
        if dir < 0 {
            return found;
        }
        let mut buffer = [0u64; 512];
        loop {
            let size = std::mem::size_of_val(&buffer);
            let count = libc::syscall(libc::SYS_getdents64, dir, buffer.as_mut_ptr(), size);
            if count <= 0 {
                break;
            }
            let (mut at, start) = (0, buffer.as_ptr().cast::<u8>());
            while at < count as usize {
                let entry = start.add(at).cast::<libc::dirent64>();
                let name = CStr::from_ptr(ptr::addr_of!((*entry).d_name).cast());
                if let Some(fd) = name
                    .to_str()
                    .ok()
                    .and_then(|name| name.parse::<c_int>().ok())
                {
                    found.push(fd);
                }
                at += usize::from((*entry).d_reclen);
            }
        }
        s3afs::sys::close(dir);
        found
    }
}

#[cfg(target_os = "macos")]
mod os {
    use super::*;
    use std::{ffi::CStr, ptr};

    pub use libc::__error as errno_location;

    /// Linux has a flag by which an empty path stands for the descriptor.
    pub fn empty_allowed(_flags: c_int) -> bool {
        false
    }

    pub fn micros(time: &libc::timeval) -> i64 {
        time.tv_usec.into()
    }

    pub fn bits(mode: libc::mode_t) -> u32 {
        mode.into()
    }

    pub use libc::{fstat as stat_fd, fstatat as stat_at, umask};

    /// With a null path, this changes the open file.
    pub unsafe fn set_times(
        dirfd: c_int,
        path: *const c_char,
        times: *const timespec,
        flags: c_int,
    ) -> c_int {
        if path.is_null() {
            libc::futimens(dirfd, times)
        } else {
            libc::utimensat(dirfd, path, times, flags)
        }
    }

    pub unsafe fn descriptor_flags(fd: c_int) -> c_int {
        libc::fcntl(fd, libc::F_GETFD)
    }

    pub unsafe fn rename(from: Place, to: Place, flags: c_uint) -> c_int {
        if flags == 0 {
            return libc::renameat(from.0, from.1, to.0, to.1);
        }
        libc::renameatx_np(from.0, from.1, to.0, to.1, flags)
    }

    pub unsafe fn link(from: Place, to: Place, flags: c_int) -> c_int {
        libc::linkat(from.0, from.1, to.0, to.1, flags)
    }

    /// `getcwd` opens the directory through this library, which would ask again.
    pub unsafe fn cwd() -> Option<Vec<u8>> {
        let mut info: libc::proc_vnodepathinfo = std::mem::zeroed();
        let size = size_of::<libc::proc_vnodepathinfo>() as c_int;
        let into = (&raw mut info).cast();
        let kind = libc::PROC_PIDVNODEPATHINFO;
        let filled = libc::proc_pidinfo(libc::getpid(), kind, 0, into, size);
        let path = CStr::from_ptr((&raw const info.pvi_cdir.vip_path).cast()).to_bytes();
        (filled == size && !path.is_empty()).then(|| path.to_vec())
    }

    /// The path of an open directory.
    pub unsafe fn dir(fd: c_int) -> Option<Vec<u8>> {
        let mut buffer: [c_char; libc::PATH_MAX as usize] = [0; libc::PATH_MAX as usize];
        let found = libc::fcntl(fd, libc::F_GETPATH, buffer.as_mut_ptr()) == 0;
        found.then(|| CStr::from_ptr(buffer.as_ptr()).to_bytes().to_vec())
    }

    /// Pipes that are open now.
    pub unsafe fn descriptors() -> Vec<c_int> {
        let list = |into: *mut libc::proc_fdinfo, size: usize| {
            let kind = libc::PROC_PIDLISTFDS;
            let filled = libc::proc_pidinfo(libc::getpid(), kind, 0, into.cast(), size as c_int);
            filled.max(0) as usize / size_of::<libc::proc_fdinfo>()
        };
        let mut all: Vec<libc::proc_fdinfo> = Vec::with_capacity(list(ptr::null_mut(), 0) + 16);
        let room = all.capacity() * size_of::<libc::proc_fdinfo>();
        let filled = list(all.as_mut_ptr(), room);
        all.set_len(filled.min(all.capacity()));
        all.iter()
            .filter(|entry| entry.proc_fdtype == libc::PROX_FDTYPE_PIPE as u32)
            .map(|entry| entry.proc_fd)
            .collect()
    }
}

pub use os::*;
