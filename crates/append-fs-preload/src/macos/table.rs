//! Pairs of functions that the loader reads from this library. It redirects
//! calls of the second to the first, in all others.

use crate::{files, macos, paths, process};

#[repr(C)]
struct Pair {
    replacement: *const (),
    original: *const (),
}

// SAFETY: these are addresses of functions.
unsafe impl Sync for Pair {}

macro_rules! table {
    ($($original:path => $replacement:path;)*) => {
        $(const _: () = {
            #[used]
            #[link_section = "__DATA,__interpose"]
            static PAIR: Pair = Pair {
                replacement: $replacement as *const (),
                original: $original as *const (),
            };
        };)*
    };
}

/// For names that the `libc` crate does not declare.
macro_rules! symbols {
    ($($symbol:literal => $replacement:path;)*) => {
        $(const _: () = {
            extern "C" {
                #[link_name = $symbol]
                fn original();
            }
            table! { original => $replacement; }
        };)*
    };
}

table! {
    // Files.
    libc::open => macos::files::open;
    libc::openat => macos::files::openat;
    libc::fcntl => macos::files::fcntl;
    libc::ioctl => macos::files::ioctl;
    libc::sendfile => macos::files::sendfile;
    libc::lseek => macos::files::lseek;
    libc::clonefile => macos::files::clonefile;
    libc::clonefileat => macos::files::clonefileat;
    libc::fclonefileat => macos::files::fclonefileat;
    libc::getattrlist => macos::files::getattrlist;
    libc::getattrlistat => macos::files::getattrlistat;
    libc::fgetattrlist => macos::files::fgetattrlist;
    libc::getattrlistbulk => macos::files::getattrlistbulk;
    libc::setattrlist => macos::files::setattrlist;
    libc::setattrlistat => macos::files::setattrlistat;
    libc::fsetattrlist => macos::files::fsetattrlist;
    libc::creat => files::creat;
    libc::close => files::close;
    libc::read => files::read;
    libc::pread => files::pread;
    libc::write => files::write;
    libc::pwrite => files::pwrite;
    libc::readv => files::readv;
    libc::writev => files::writev;
    libc::preadv => files::preadv;
    libc::pwritev => files::pwritev;
    libc::fsync => files::fsync;
    libc::dup => files::dup;
    libc::dup2 => files::dup2;
    libc::flock => files::flock;
    libc::lockf => files::lockf;
    libc::mmap => files::mmap;
    libc::poll => files::poll;
    macos::real::fdatasync => files::fdatasync;
    macos::dirs::original => macos::dirs::getdirentries64;
    macos::guarded::original::guarded_open_np => macos::guarded::guarded_open_np;
    macos::guarded::original::guarded_open_dprotected_np => macos::guarded::guarded_open_dprotected_np;
    macos::guarded::original::guarded_close_np => macos::guarded::guarded_close_np;
    macos::guarded::original::guarded_write_np => macos::guarded::guarded_write_np;
    macos::guarded::original::guarded_pwrite_np => macos::guarded::guarded_pwrite_np;
    macos::guarded::original::guarded_writev_np => macos::guarded::guarded_writev_np;
    macos::guarded::original::change_fdguard_np => macos::guarded::change_fdguard_np;
    // Paths.
    libc::stat => paths::stat;
    libc::lstat => paths::lstat;
    libc::fstat => paths::fstat;
    libc::fstatat => paths::fstatat;
    libc::access => paths::access;
    libc::faccessat => paths::faccessat;
    libc::chmod => paths::chmod;
    libc::fchmodat => paths::fchmodat;
    libc::fchmod => paths::fchmod;
    libc::chown => paths::chown;
    libc::lchown => paths::lchown;
    libc::fchownat => paths::fchownat;
    libc::fchown => paths::fchown;
    libc::truncate => paths::truncate;
    libc::ftruncate => paths::ftruncate;
    libc::utimensat => paths::utimensat;
    libc::futimens => paths::futimens;
    libc::utimes => paths::utimes;
    libc::lutimes => paths::lutimes;
    libc::futimes => paths::futimes;
    libc::utime => paths::utime;
    libc::mkdir => paths::mkdir;
    libc::mkdirat => paths::mkdirat;
    libc::unlink => paths::unlink;
    libc::rmdir => paths::rmdir;
    libc::unlinkat => paths::unlinkat;
    libc::rename => paths::rename;
    libc::renameat => paths::renameat;
    libc::link => paths::link;
    libc::linkat => paths::linkat;
    libc::symlink => paths::symlink;
    libc::symlinkat => paths::symlinkat;
    libc::readlink => paths::readlink;
    libc::readlinkat => paths::readlinkat;
    libc::mknod => paths::mknod;
    libc::mkfifo => paths::mkfifo;
    libc::renamex_np => macos::paths::renamex_np;
    libc::renameatx_np => macos::paths::renameatx_np;
    libc::lchmod => macos::paths::lchmod;
    libc::chflags => macos::paths::chflags;
    libc::lchflags => macos::paths::lchflags;
    libc::fchflags => macos::paths::fchflags;
    libc::statfs => macos::paths::statfs;
    libc::fstatfs => macos::paths::fstatfs;
    libc::pathconf => macos::paths::pathconf;
    libc::fpathconf => macos::paths::fpathconf;
    libc::getxattr => macos::paths::getxattr;
    libc::fgetxattr => macos::paths::fgetxattr;
    libc::listxattr => macos::paths::listxattr;
    libc::flistxattr => macos::paths::flistxattr;
    libc::setxattr => macos::paths::setxattr;
    libc::fsetxattr => macos::paths::fsetxattr;
    libc::removexattr => macos::paths::removexattr;
    libc::fremovexattr => macos::paths::fremovexattr;
    macos::paths::original_statx_np => macos::paths::statx_np;
    macos::paths::original_lstatx_np => macos::paths::lstatx_np;
    macos::paths::original_fstatx_np => macos::paths::fstatx_np;
    macos::paths::original_chmodx_np => macos::paths::chmodx_np;
    macos::paths::original_fchmodx_np => macos::paths::fchmodx_np;
    // The process.
    libc::umask => process::umask;
    libc::chdir => process::chdir;
    libc::fchdir => process::fchdir;
    libc::getcwd => process::getcwd;
    libc::realpath => process::realpath;
    libc::execve => process::execve;
    macos::real::posix_spawn => process::posix_spawn;
}

// What the C library itself calls, for example to fill a stream's buffer.
symbols! {
    "open$NOCANCEL" => macos::files::open;
    "openat$NOCANCEL" => macos::files::openat;
    "fcntl$NOCANCEL" => macos::files::fcntl;
    "close$NOCANCEL" => files::close;
    "read$NOCANCEL" => files::read;
    "pread$NOCANCEL" => files::pread;
    "write$NOCANCEL" => files::write;
    "pwrite$NOCANCEL" => files::pwrite;
    "readv$NOCANCEL" => files::readv;
    "writev$NOCANCEL" => files::writev;
    "preadv$NOCANCEL" => files::preadv;
    "pwritev$NOCANCEL" => files::pwritev;
    "fsync$NOCANCEL" => files::fsync;
    "lockf$NOCANCEL" => files::lockf;
    "vfork" => process::vfork;
    "poll$NOCANCEL" => files::poll;
}

// The `libc` crate declares names that mean 64-bit inode numbers. These are
// others for the same.
#[cfg(target_arch = "x86_64")]
symbols! {
    "stat64" => paths::stat;
    "lstat64" => paths::lstat;
    "fstat64" => paths::fstat;
    "fstatat64" => paths::fstatat;
    "statfs64" => macos::paths::statfs;
    "fstatfs64" => macos::paths::fstatfs;
    "realpath" => process::realpath;
}
