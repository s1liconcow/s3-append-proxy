//! Buffered stdio. glibc reads and writes ordinary streams through internal
//! calls that cannot be interposed, so managed streams use cookies.

use crate::{export, files, next, state::*};
use libc::{c_char, c_int, c_void, off_t, size_t, ssize_t, FILE};
use std::{
    collections::HashMap,
    ffi::CStr,
    ptr,
    sync::{Mutex, MutexGuard, PoisonError},
};

#[repr(C)]
struct Functions {
    read: unsafe extern "C" fn(*mut c_void, *mut c_char, size_t) -> ssize_t,
    write: unsafe extern "C" fn(*mut c_void, *const c_char, size_t) -> ssize_t,
    seek: unsafe extern "C" fn(*mut c_void, *mut off_t, c_int) -> c_int,
    close: unsafe extern "C" fn(*mut c_void) -> c_int,
}

extern "C" {
    fn fopencookie(cookie: *mut c_void, mode: *const c_char, functions: Functions) -> *mut FILE;
    static mut stdin: *mut FILE;
    static mut stdout: *mut FILE;
    static mut stderr: *mut FILE;
}

static OPEN: Mutex<Option<HashMap<usize, c_int>>> = Mutex::new(None);

fn open_streams() -> MutexGuard<'static, Option<HashMap<usize, c_int>>> {
    OPEN.lock().unwrap_or_else(PoisonError::into_inner)
}

fn descriptor(stream: *mut FILE) -> Option<c_int> {
    open_streams().as_ref()?.get(&(stream as usize)).copied()
}

// The cookie is the descriptor number itself.
unsafe extern "C" fn cookie_read(
    cookie: *mut c_void,
    buffer: *mut c_char,
    count: size_t,
) -> ssize_t {
    files::read(cookie as c_int, buffer.cast(), count)
}

unsafe extern "C" fn cookie_write(
    cookie: *mut c_void,
    buffer: *const c_char,
    count: size_t,
) -> ssize_t {
    let mut done = 0;
    while done < count {
        let wrote = files::write(cookie as c_int, buffer.add(done).cast(), count - done);
        if wrote <= 0 {
            // Zero tells stdio that the write failed.
            return if done > 0 { done as ssize_t } else { 0 };
        }
        done += wrote as usize;
    }
    done as ssize_t
}

unsafe extern "C" fn cookie_seek(cookie: *mut c_void, offset: *mut off_t, whence: c_int) -> c_int {
    let result = files::lseek(cookie as c_int, *offset, whence);
    if result < 0 {
        return -1;
    }
    *offset = result;
    0
}

unsafe extern "C" fn cookie_close(cookie: *mut c_void) -> c_int {
    files::close(cookie as c_int)
}

unsafe fn wrap(fd: c_int, mode: *const c_char) -> *mut FILE {
    let functions = Functions {
        read: cookie_read,
        write: cookie_write,
        seek: cookie_seek,
        close: cookie_close,
    };
    let stream = fopencookie(fd as usize as *mut c_void, mode, functions);
    if !stream.is_null() {
        open_streams()
            .get_or_insert_with(HashMap::new)
            .insert(stream as usize, fd);
    }
    stream
}

/// Open flags for a stdio mode string.
fn flags(mode: &[u8]) -> Option<c_int> {
    let update = mode.contains(&b'+');
    let access = |only| if update { libc::O_RDWR } else { only };
    let mut flags = match mode.first()? {
        b'r' => access(libc::O_RDONLY),
        b'w' => access(libc::O_WRONLY) | libc::O_CREAT | libc::O_TRUNC,
        b'a' => access(libc::O_WRONLY) | libc::O_CREAT | libc::O_APPEND,
        _ => return None,
    };
    if mode.contains(&b'x') {
        flags |= libc::O_EXCL;
    }
    if mode.contains(&b'e') {
        flags |= libc::O_CLOEXEC;
    }
    Some(flags)
}

export!(fopen | fopen64(path: *const c_char, mode: *const c_char) -> *mut FILE {
    if config().is_none() || matches!(route(libc::AT_FDCWD, path), Route::Native) {
        return next!(fopen64(path => *const c_char, mode => *const c_char) -> *mut FILE);
    }
    let Some(flags) = flags(CStr::from_ptr(mode).to_bytes()) else {
        set_errno(libc::EINVAL);
        return ptr::null_mut();
    };
    match files::open_managed(libc::AT_FDCWD, path, flags, 0o666) {
        Ok(Ok(fd)) => wrap(fd, mode),
        Ok(Err(code)) => {
            set_errno(code);
            ptr::null_mut()
        }
        Err(redirected) => {
            let (_, path) = native_target(libc::AT_FDCWD, path, &redirected);
            next!(fopen64(path => *const c_char, mode => *const c_char) -> *mut FILE)
        }
    }
});
export!(fdopen(fd: c_int, mode: *const c_char) -> *mut FILE {
    match file(fd) {
        Some(_) => wrap(fd, mode),
        None => next!(fdopen(fd => c_int, mode => *const c_char) -> *mut FILE),
    }
});
export!(freopen | freopen64(path: *const c_char, mode: *const c_char, stream: *mut FILE) -> *mut FILE {
    let managed = descriptor(stream).is_some() || matches!(route(libc::AT_FDCWD, path), Route::Managed(_));
    if managed {
        // An existing stream cannot change between native and managed.
        set_errno(libc::EOPNOTSUPP);
        return ptr::null_mut();
    }
    next!(freopen64(path => *const c_char, mode => *const c_char, stream => *mut FILE) -> *mut FILE)
});
export!(fclose(stream: *mut FILE) -> c_int {
    if config().is_some() {
        if let Some(open) = open_streams().as_mut() {
            open.remove(&(stream as usize));
        }
        let mut standard = STANDARD.lock().unwrap_or_else(PoisonError::into_inner);
        for slot in standard.iter_mut() {
            if slot.cookie == stream as usize {
                slot.cookie = 0;
            }
        }
    }
    next!(fclose(stream => *mut FILE) -> c_int)
});
export!(fileno | fileno_unlocked(stream: *mut FILE) -> c_int {
    match descriptor(stream) {
        Some(fd) => fd,
        None => next!(fileno_unlocked(stream => *mut FILE) -> c_int),
    }
});

/// The standard streams, which programs use without opening them.
struct Standard {
    original: usize,
    cookie: usize,
    managed: bool,
}

static STANDARD: Mutex<[Standard; 3]> = Mutex::new(
    [const {
        Standard {
            original: 0,
            cookie: 0,
            managed: false,
        }
    }; 3],
);

/// Note that a descriptor was replaced or closed. Point the standard stream on
/// that number at a stream which can reach what is now behind it.
pub fn replaced(fd: c_int, managed: bool) {
    if !(0..3).contains(&fd) || config().is_none() {
        return;
    }
    let mut standard = STANDARD.lock().unwrap_or_else(PoisonError::into_inner);
    let slot = &mut standard[fd as usize];
    if slot.managed == managed {
        return;
    }
    slot.managed = managed;
    unsafe {
        let variable = match fd {
            0 => &raw mut stdin,
            1 => &raw mut stdout,
            _ => &raw mut stderr,
        };
        if managed {
            slot.original = *variable as usize;
            if slot.cookie == 0 {
                let mode = if fd == 0 { c"r" } else { c"w" };
                let stream = wrap(fd, mode.as_ptr());
                if stream.is_null() {
                    return;
                }
                if fd == 2 {
                    libc::setvbuf(stream, ptr::null_mut(), libc::_IONBF, 0);
                }
                slot.cookie = stream as usize;
            }
            *variable = slot.cookie as *mut FILE;
        } else if slot.original != 0 {
            *variable = slot.original as *mut FILE;
        }
    }
}
