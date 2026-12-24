//! Startup, the working directory, `exec`, and closing ranges of descriptors.

use crate::{export, files, next, paths, state::*, streams};
use libc::{c_char, c_int, c_uint, c_void, mode_t, pid_t, size_t};
use s3afs::protocol::{Request, Response};
use std::{
    ffi::CStr,
    ptr,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

static UMASK: AtomicU32 = AtomicU32::new(0o022);
const CWD: &CStr = c"S3AFS_CWD";

pub fn umask_value() -> mode_t {
    UMASK.load(Ordering::Relaxed)
}

export!(umask(mask: mode_t) -> mode_t {
    UMASK.store(mask & 0o777, Ordering::Relaxed);
    libc::syscall(libc::SYS_umask, mask) as mode_t
});

#[used]
#[link_section = ".init_array"]
static START: unsafe extern "C" fn() = start;

unsafe extern "C" fn start() {
    let Some(config) = config() else {
        return;
    };
    let saved = errno();
    let mask = libc::syscall(libc::SYS_umask, 0o077) as mode_t;
    umask(mask);
    install_fork_handlers();
    unsafe extern "C" fn child() {
        forget_locks();
    }
    libc::pthread_atfork(None, None, Some(child));
    adopt_inherited(config);
    let cwd = libc::getenv(CWD.as_ptr());
    if !cwd.is_null() && *cwd != 0 {
        let _ = enter(cwd);
    }
    set_errno(saved);
}

/// Recognize managed descriptors inherited across `exec`.
unsafe fn adopt_inherited(config: &Config) {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    let dir = libc::syscall(
        libc::SYS_openat,
        libc::AT_FDCWD,
        c"/proc/self/fd".as_ptr(),
        flags,
    ) as c_int;
    if dir < 0 {
        return;
    }
    let mut found = Vec::new();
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
    s3afs::client::close(dir);
    for fd in found {
        let mode = libc::syscall(libc::SYS_fcntl, fd, libc::F_GETFL) as c_int;
        if mode & (libc::O_ACCMODE | libc::O_NONBLOCK) != libc::O_RDONLY | libc::O_NONBLOCK {
            continue;
        }
        let Some(handle) = anchor(fd) else {
            continue;
        };
        let Ok(reply) = config.call(&Request::Attach { handle }) else {
            continue;
        };
        if let Response::Opened { attr, .. } = reply.response {
            let file = File {
                handle,
                ino: attr.ino,
                kind: attr.kind,
                wrote: false.into(),
            };
            remember(fd, Arc::new(file));
            streams::replaced(fd, true);
        }
    }
}

/// Make a managed directory the working directory.
unsafe fn enter(path: *const c_char) -> Result<c_int, Option<Vec<u8>>> {
    let flags = libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC;
    let searchable = request(libc::AT_FDCWD, path, |at| Request::Access {
        at,
        mask: libc::X_OK as u32,
        follow: true,
    });
    match searchable {
        Outcome::Reply(_) => {}
        Outcome::Failed(code) => return Ok(fail(code)),
        Outcome::Native(path) => return Err(path),
    }
    match files::open_managed(libc::AT_FDCWD, path, flags, 0)? {
        Ok(fd) => Ok(adopt_cwd(fd)),
        Err(code) => Ok(fail(code)),
    }
}

/// Keep a private copy of a directory descriptor as the working directory.
unsafe fn adopt_cwd(fd: c_int) -> c_int {
    let Some(file) = file(fd) else {
        return fail(libc::EBADF);
    };
    let copy = libc::syscall(libc::SYS_fcntl, fd, libc::F_DUPFD_CLOEXEC, s3afs::FLOOR) as c_int;
    files::close(fd);
    if copy < 0 {
        return -1;
    }
    set_cwd(Some((copy, file.handle)));
    let path = config()
        .ok_or(libc::EIO)
        .and_then(|config| paths::dir_path(config, file.handle));
    if let Ok(mut path) = path {
        // Programs started from here begin in the same directory.
        path.push(0);
        libc::setenv(CWD.as_ptr(), path.as_ptr().cast(), 1);
    }
    0
}

unsafe fn leave() {
    set_cwd(None);
    libc::unsetenv(CWD.as_ptr());
}

export!(chdir(path: *const c_char) -> c_int {
    if config().is_none() {
        return next!(chdir(path => *const c_char) -> c_int);
    }
    match enter(path) {
        Ok(result) => result,
        Err(redirected) => {
            let (_, path) = native_target(libc::AT_FDCWD, path, &redirected);
            let result = next!(chdir(path => *const c_char) -> c_int);
            if result == 0 {
                leave();
            }
            result
        }
    }
});
export!(fchdir(fd: c_int) -> c_int {
    match file(fd) {
        Some(file) if file.kind != s3afs::protocol::Kind::Dir => fail(libc::ENOTDIR),
        Some(_) => {
            let copy = files::dup(fd);
            if copy < 0 { -1 } else { adopt_cwd(copy) }
        }
        None => {
            let result = next!(fchdir(fd => c_int) -> c_int);
            if result == 0 && config().is_some() {
                leave();
            }
            result
        }
    }
});

/// Store a path in the caller's buffer, or in a new one.
unsafe fn deliver(path: &[u8], buffer: *mut c_char, size: size_t) -> *mut c_char {
    let needed = path.len() + 1;
    let out = if buffer.is_null() {
        libc::malloc(if size == 0 { needed } else { size }).cast::<c_char>()
    } else {
        buffer
    };
    if out.is_null() {
        return out;
    }
    if size != 0 && size < needed {
        if buffer.is_null() {
            libc::free(out.cast());
        }
        set_errno(libc::ERANGE);
        return ptr::null_mut();
    }
    out.copy_from_nonoverlapping(path.as_ptr().cast(), path.len());
    *out.add(path.len()) = 0;
    out
}

unsafe fn working_dir(buffer: *mut c_char, size: size_t) -> Option<*mut c_char> {
    let (config, handle) = (config()?, cwd()?);
    Some(match paths::dir_path(config, handle) {
        Ok(path) => deliver(&path, buffer, size),
        Err(code) => {
            set_errno(code);
            ptr::null_mut()
        }
    })
}

export!(getcwd(buffer: *mut c_char, size: size_t) -> *mut c_char {
    if !buffer.is_null() && size == 0 {
        set_errno(libc::EINVAL);
        return ptr::null_mut();
    }
    match working_dir(buffer, size) {
        Some(path) => path,
        None => next!(getcwd(buffer => *mut c_char, size => size_t) -> *mut c_char),
    }
});
export!(__getcwd_chk(buffer: *mut c_char, size: size_t, _limit: size_t) -> *mut c_char {
    getcwd(buffer, size)
});
export!(get_current_dir_name() -> *mut c_char {
    match working_dir(ptr::null_mut(), 0) {
        Some(path) => path,
        None => next!(get_current_dir_name() -> *mut c_char),
    }
});

unsafe fn resolve(path: *const c_char, buffer: *mut c_char) -> Option<*mut c_char> {
    if matches!(route(libc::AT_FDCWD, path), Route::Native) {
        return None;
    }
    match paths::canonical(path) {
        Ok(Ok(path)) => Some(deliver(&path, buffer, 0)),
        Ok(Err(code)) => {
            set_errno(code);
            Some(ptr::null_mut())
        }
        Err(Some(target)) => Some(realpath(target.as_ptr().cast(), buffer)),
        Err(None) => {
            set_errno(libc::EXDEV);
            Some(ptr::null_mut())
        }
    }
}

export!(realpath(path: *const c_char, buffer: *mut c_char) -> *mut c_char {
    match resolve(path, buffer) {
        Some(path) => path,
        None => next!(realpath(path => *const c_char, buffer => *mut c_char) -> *mut c_char),
    }
});
export!(__realpath_chk(path: *const c_char, buffer: *mut c_char, _limit: size_t) -> *mut c_char {
    realpath(path, buffer)
});
export!(canonicalize_file_name(path: *const c_char) -> *mut c_char {
    realpath(path, ptr::null_mut())
});

/// Fill in the `XXXXXX` of a template until `create` succeeds.
unsafe fn temporary(
    template: *mut c_char,
    suffix: c_int,
    mut create: impl FnMut(*const c_char) -> c_int,
) -> c_int {
    let length = libc::strlen(template);
    let Some(start) = length.checked_sub(6 + suffix.max(0) as usize) else {
        return fail(libc::EINVAL);
    };
    let field = std::slice::from_raw_parts_mut(template.add(start).cast::<u8>(), 6);
    if field != b"XXXXXX" {
        return fail(libc::EINVAL);
    }
    const LETTERS: &[u8; 62] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    for _ in 0..100 {
        let mut random = [0u8; 6];
        libc::syscall(libc::SYS_getrandom, random.as_mut_ptr(), random.len(), 0);
        for (slot, byte) in field.iter_mut().zip(random) {
            *slot = LETTERS[byte as usize % LETTERS.len()];
        }
        let result = create(template);
        if result >= 0 || errno() != libc::EEXIST {
            return result;
        }
    }
    field.copy_from_slice(b"XXXXXX");
    fail(libc::EEXIST)
}

unsafe fn temporary_file(template: *mut c_char, suffix: c_int, flags: c_int) -> Option<c_int> {
    if matches!(route(libc::AT_FDCWD, template), Route::Native) {
        return None;
    }
    let flags = flags & !libc::O_ACCMODE | libc::O_RDWR | libc::O_CREAT | libc::O_EXCL;
    Some(temporary(template, suffix, |path| {
        files::open(path, flags, 0o600)
    }))
}

export!(mkstemp | mkstemp64(template: *mut c_char) -> c_int {
    match temporary_file(template, 0, 0) {
        Some(fd) => fd,
        None => next!(mkstemp64(template => *mut c_char) -> c_int),
    }
});
export!(mkostemp | mkostemp64(template: *mut c_char, flags: c_int) -> c_int {
    match temporary_file(template, 0, flags) {
        Some(fd) => fd,
        None => next!(mkostemp64(template => *mut c_char, flags => c_int) -> c_int),
    }
});
export!(mkstemps | mkstemps64(template: *mut c_char, suffix: c_int) -> c_int {
    match temporary_file(template, suffix, 0) {
        Some(fd) => fd,
        None => next!(mkstemps64(template => *mut c_char, suffix => c_int) -> c_int),
    }
});
export!(mkostemps | mkostemps64(template: *mut c_char, suffix: c_int, flags: c_int) -> c_int {
    match temporary_file(template, suffix, flags) {
        Some(fd) => fd,
        None => next!(mkostemps64(template => *mut c_char, suffix => c_int, flags => c_int) -> c_int),
    }
});
export!(mkdtemp(template: *mut c_char) -> *mut c_char {
    if matches!(route(libc::AT_FDCWD, template), Route::Native) {
        return next!(mkdtemp(template => *mut c_char) -> *mut c_char);
    }
    match temporary(template, 0, |path| paths::mkdir(path, 0o700)) {
        0 => template,
        _ => ptr::null_mut(),
    }
});

/// Close a range of descriptors without losing this library's own state.
unsafe fn before_closing(first: c_uint, last: c_uint) {
    if let Some(config) = config() {
        config.client.disconnect();
        forget_range(
            first.min(c_int::MAX as c_uint) as c_int,
            last.min(c_int::MAX as c_uint) as c_int,
        );
    }
}

/// The working directory's descriptor, if a range would close it.
fn kept(first: c_uint, last: c_uint) -> Option<c_uint> {
    (s3afs::FLOOR as c_uint..=last.min(65_536))
        .skip_while(|fd| *fd < first)
        .take_while(|fd| *fd < s3afs::FLOOR as c_uint + 64)
        .find(|fd| internal(*fd as c_int))
}

export!(close_range(first: c_uint, last: c_uint, flags: c_int) -> c_int {
    if flags & libc::CLOSE_RANGE_CLOEXEC as c_int == 0 {
        before_closing(first, last);
        if let Some(keep) = kept(first, last) {
            let below = keep > first && libc::syscall(libc::SYS_close_range, first, keep - 1, flags) != 0;
            let above = keep < last && libc::syscall(libc::SYS_close_range, keep + 1, last, flags) != 0;
            return if below || above { -1 } else { 0 };
        }
    }
    libc::syscall(libc::SYS_close_range, first, last, flags) as c_int
});

#[no_mangle]
pub unsafe extern "C" fn closefrom(first: c_int) {
    close_range(first.max(0) as c_uint, c_uint::MAX, 0);
}

/// An environment that tells the new program its managed working directory.
unsafe fn environment(envp: *const *const c_char) -> Option<(Vec<*const c_char>, Vec<u8>)> {
    let config = config()?;
    let name = CWD.to_bytes();
    let mut list = Vec::new();
    let mut at = envp;
    while !at.is_null() && !(*at).is_null() {
        let text = CStr::from_ptr(*at).to_bytes();
        // Shells pass on their own copy, which may be out of date.
        if !(text.starts_with(name) && text.get(name.len()) == Some(&b'=')) {
            list.push(*at);
        }
        at = at.add(1);
    }
    let mut entry = Vec::new();
    if let Some(path) = cwd().and_then(|handle| paths::dir_path(config, handle).ok()) {
        entry.extend_from_slice(name);
        entry.push(b'=');
        entry.extend_from_slice(&path);
        entry.push(0);
        list.push(entry.as_ptr().cast());
    }
    list.push(ptr::null());
    Some((list, entry))
}

// A `vfork` child runs in its parent's memory, where closing descriptors would
// change the parent's table. Give it a copy instead.
export!(vfork() -> pid_t {
    libc::fork()
});

type Strings = *const *const c_char;

extern "C" {
    static environ: Strings;
}

export!(execve(path: *const c_char, argv: Strings, envp: Strings) -> c_int {
    let changed = environment(envp);
    let envp = changed.as_ref().map_or(envp, |(list, _)| list.as_ptr());
    next!(execve(path => *const c_char, argv => Strings, envp => Strings) -> c_int)
});
export!(execvpe(name: *const c_char, argv: Strings, envp: Strings) -> c_int {
    let changed = environment(envp);
    let envp = changed.as_ref().map_or(envp, |(list, _)| list.as_ptr());
    next!(execvpe(name => *const c_char, argv => Strings, envp => Strings) -> c_int)
});
export!(execv(path: *const c_char, argv: Strings) -> c_int {
    execve(path, argv, environ)
});
export!(execvp(name: *const c_char, argv: Strings) -> c_int {
    execvpe(name, argv, environ)
});

export!(posix_spawn(pid: *mut pid_t, path: *const c_char, actions: *const c_void, attributes: *const c_void, argv: Strings, envp: Strings) -> c_int {
    let changed = environment(envp);
    let envp = changed.as_ref().map_or(envp, |(list, _)| list.as_ptr());
    next!(posix_spawn(pid => *mut pid_t, path => *const c_char, actions => *const c_void, attributes => *const c_void, argv => Strings, envp => Strings) -> c_int)
});
export!(posix_spawnp(pid: *mut pid_t, name: *const c_char, actions: *const c_void, attributes: *const c_void, argv: Strings, envp: Strings) -> c_int {
    let changed = environment(envp);
    let envp = changed.as_ref().map_or(envp, |(list, _)| list.as_ptr());
    next!(posix_spawnp(pid => *mut pid_t, name => *const c_char, actions => *const c_void, attributes => *const c_void, argv => Strings, envp => Strings) -> c_int)
});
