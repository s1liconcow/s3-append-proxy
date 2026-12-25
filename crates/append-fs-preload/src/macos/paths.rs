//! Attributes that Linux does not have, or passes differently.

use crate::{paths::*, set_call, state::*};
use libc::{c_char, c_int, c_long, c_uint, c_void, gid_t, mode_t, size_t, ssize_t, uid_t};
use s3afs::{
    protocol::{SetAttr, StatFs},
    DEVICE,
};

const FDCWD: c_int = libc::AT_FDCWD;
const NOFOLLOW: c_int = libc::AT_SYMLINK_NOFOLLOW;

pub unsafe extern "C" fn renamex_np(
    from: *const c_char,
    to: *const c_char,
    flags: c_uint,
) -> c_int {
    rename_at((FDCWD, from), (FDCWD, to), flags)
}

pub unsafe extern "C" fn renameatx_np(
    from_fd: c_int,
    from: *const c_char,
    to_fd: c_int,
    to: *const c_char,
    flags: c_uint,
) -> c_int {
    rename_at((from_fd, from), (to_fd, to), flags)
}

pub unsafe extern "C" fn lchmod(path: *const c_char, mode: mode_t) -> c_int {
    fchmodat(FDCWD, path, mode, NOFOLLOW)
}

/// The only flags that a file in a volume can have are none.
macro_rules! flags {
    ($($name:ident ( $target:ident : $type:ty ) if $managed:expr;)*) => {
        $(pub unsafe extern "C" fn $name($target: $type, flags: c_uint) -> c_int {
            match ($managed, flags) {
                (false, _) => libc::$name($target, flags),
                (true, 0) => 0,
                (true, _) => fail(libc::ENOTSUP),
            }
        })*
    };
}

flags! {
    chflags(path: *const c_char) if managed(path);
    lchflags(path: *const c_char) if managed(path);
    fchflags(fd: c_int) if file(fd).is_some();
}

extern "C" {
    fn filesec_get_property(security: *mut c_void, property: c_int, value: *mut c_void) -> c_int;
}

type Stat = *mut libc::stat;
type Security = *mut c_void;

/// The variants of `stat` and `chmod` that also carry access control lists.
mod original {
    use super::*;

    extern "C" {
        #[cfg_attr(target_arch = "x86_64", link_name = "statx_np$INODE64")]
        pub fn statx_np(path: *const c_char, out: Stat, security: Security) -> c_int;
        #[cfg_attr(target_arch = "x86_64", link_name = "lstatx_np$INODE64")]
        pub fn lstatx_np(path: *const c_char, out: Stat, security: Security) -> c_int;
        #[cfg_attr(target_arch = "x86_64", link_name = "fstatx_np$INODE64")]
        pub fn fstatx_np(fd: c_int, out: Stat, security: Security) -> c_int;
        pub fn chmodx_np(path: *const c_char, security: Security) -> c_int;
        pub fn fchmodx_np(fd: c_int, security: Security) -> c_int;
    }
}
pub use original::{
    chmodx_np as original_chmodx_np, fchmodx_np as original_fchmodx_np,
    fstatx_np as original_fstatx_np, lstatx_np as original_lstatx_np,
    statx_np as original_statx_np,
};

// Leaving `security` alone says that there is no list.
pub unsafe extern "C" fn statx_np(path: *const c_char, out: Stat, security: Security) -> c_int {
    if managed(path) {
        return stat_at(FDCWD, path, out, 0);
    }
    original::statx_np(path, out, security)
}

pub unsafe extern "C" fn lstatx_np(path: *const c_char, out: Stat, security: Security) -> c_int {
    if managed(path) {
        return stat_at(FDCWD, path, out, NOFOLLOW);
    }
    original::lstatx_np(path, out, security)
}

pub unsafe extern "C" fn fstatx_np(fd: c_int, out: Stat, security: Security) -> c_int {
    if file(fd).is_some() {
        return stat_fd(fd, out);
    }
    original::fstatx_np(fd, out, security)
}

/// The owner and mode in a `filesec_t`, without its access control list.
unsafe fn security_change(security: Security) -> SetAttr {
    const OWNER: c_int = 1;
    const GROUP: c_int = 2;
    const MODE: c_int = 4;
    let (mut uid, mut gid, mut mode): (uid_t, gid_t, mode_t) = (0, 0, 0);
    let has = |property, value: *mut c_void| filesec_get_property(security, property, value) == 0;
    SetAttr {
        uid: has(OWNER, (&raw mut uid).cast()).then_some(uid),
        gid: has(GROUP, (&raw mut gid).cast()).then_some(gid),
        mode: has(MODE, (&raw mut mode).cast()).then(|| u32::from(mode) & 0o7777),
        ..SetAttr::default()
    }
}

pub unsafe extern "C" fn chmodx_np(path: *const c_char, security: Security) -> c_int {
    set_call!(FDCWD, path, true, security_change(security), |_fd, path| {
        original::chmodx_np(path, security)
    })
}

pub unsafe extern "C" fn fchmodx_np(fd: c_int, security: Security) -> c_int {
    match file(fd) {
        Some(file) => set_handle(file.handle, security_change(security)),
        None => original::fchmodx_np(fd, security),
    }
}

fn copy_name(text: &[u8], into: &mut [c_char]) {
    let count = text.len().min(into.len() - 1);
    for (slot, byte) in into.iter_mut().zip(&text[..count]) {
        *slot = *byte as c_char;
    }
}

unsafe fn fill(usage: Result<StatFs, c_int>, out: *mut libc::statfs) -> c_int {
    let (usage, config) = match (usage, config()) {
        (Ok(usage), Some(config)) => (usage, config),
        (Err(code), _) => return fail(code),
        _ => return fail(libc::EIO),
    };
    let mut result: libc::statfs = std::mem::zeroed();
    result.f_bsize = 4096;
    result.f_iosize = s3afs::BLOCK_SIZE as _;
    result.f_blocks = usage.capacity / 4096;
    result.f_bfree = usage.capacity.saturating_sub(usage.used) / 4096;
    result.f_bavail = result.f_bfree;
    result.f_files = usage.max_inodes;
    result.f_ffree = usage.max_inodes.saturating_sub(usage.inodes);
    (&raw mut result.f_fsid).cast::<i32>().write(DEVICE as i32);
    result.f_owner = libc::getuid();
    copy_name(b"s3afs", &mut result.f_fstypename);
    copy_name(b"s3afs", &mut result.f_mntfromname);
    copy_name(&config.root(), &mut result.f_mntonname);
    *out = result;
    0
}

pub unsafe extern "C" fn statfs(path: *const c_char, out: *mut libc::statfs) -> c_int {
    match usage(path, -1) {
        Some(usage) => fill(usage, out),
        None => libc::statfs(path, out),
    }
}

pub unsafe extern "C" fn fstatfs(fd: c_int, out: *mut libc::statfs) -> c_int {
    match usage(std::ptr::null(), fd) {
        Some(usage) => fill(usage, out),
        None => libc::fstatfs(fd, out),
    }
}

fn limit(name: c_int) -> c_long {
    match name {
        libc::_PC_LINK_MAX => 32_767,
        libc::_PC_NAME_MAX => 255,
        libc::_PC_PATH_MAX => libc::PATH_MAX.into(),
        libc::_PC_FILESIZEBITS => 64,
        libc::_PC_CHOWN_RESTRICTED
        | libc::_PC_NO_TRUNC
        | libc::_PC_CASE_SENSITIVE
        | libc::_PC_CASE_PRESERVING => 1,
        _ => {
            set_errno(libc::EINVAL);
            -1
        }
    }
}

pub unsafe extern "C" fn pathconf(path: *const c_char, name: c_int) -> c_long {
    if managed(path) {
        return limit(name);
    }
    libc::pathconf(path, name)
}

pub unsafe extern "C" fn fpathconf(fd: c_int, name: c_int) -> c_long {
    if file(fd).is_some() {
        return limit(name);
    }
    libc::fpathconf(fd, name)
}

/// Volumes have no extended attributes.
macro_rules! xattr {
    ($($name:ident ( $target:ident : $kind:ty $(, $arg:ident : $type:ty)* ) -> $result:ty = $managed:expr;)*) => {
        $(pub unsafe extern "C" fn $name($target: $kind $(, $arg: $type)*) -> $result {
            if $managed {
                return fail::<i64>(libc::ENOTSUP) as $result;
            }
            libc::$name($target $(, $arg)*)
        })*
    };
}

xattr! {
    getxattr(path: *const c_char, name: *const c_char, value: *mut c_void, size: size_t, position: u32, options: c_int) -> ssize_t = managed(path);
    fgetxattr(fd: c_int, name: *const c_char, value: *mut c_void, size: size_t, position: u32, options: c_int) -> ssize_t = file(fd).is_some();
    listxattr(path: *const c_char, list: *mut c_char, size: size_t, options: c_int) -> ssize_t = managed(path);
    flistxattr(fd: c_int, list: *mut c_char, size: size_t, options: c_int) -> ssize_t = file(fd).is_some();
    setxattr(path: *const c_char, name: *const c_char, value: *const c_void, size: size_t, position: u32, options: c_int) -> c_int = managed(path);
    fsetxattr(fd: c_int, name: *const c_char, value: *const c_void, size: size_t, position: u32, options: c_int) -> c_int = file(fd).is_some();
    removexattr(path: *const c_char, name: *const c_char, options: c_int) -> c_int = managed(path);
    fremovexattr(fd: c_int, name: *const c_char, options: c_int) -> c_int = file(fd).is_some();
}
