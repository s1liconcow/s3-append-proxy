//! Directory streams.

use crate::{export, files, next, state::*};
use libc::{c_char, c_int, c_long, c_void, dirent, DIR};
use s3afs::protocol::{Entry, Kind, Request, Response};
use std::{
    collections::HashSet,
    ptr,
    sync::{Mutex, MutexGuard, PoisonError},
};

struct Dir {
    fd: c_int,
    handle: u64,
    /// Index of the next entry in the gateway's snapshot.
    position: u64,
    page: Vec<Entry>,
    /// Index of the first entry in `page`.
    first: u64,
    current: dirent,
}

static OPEN: Mutex<Option<HashSet<usize>>> = Mutex::new(None);

fn open_dirs() -> MutexGuard<'static, Option<HashSet<usize>>> {
    OPEN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The managed stream behind a pointer, if it is one of ours.
unsafe fn ours<'a>(dir: *mut DIR) -> Option<&'a mut Dir> {
    let known = open_dirs()
        .as_ref()
        .is_some_and(|open| open.contains(&(dir as usize)));
    known.then(|| &mut *dir.cast::<Dir>())
}

fn adopt(fd: c_int, handle: u64) -> *mut DIR {
    let dir = Box::into_raw(Box::new(Dir {
        fd,
        handle,
        position: 0,
        page: Vec::new(),
        first: 0,
        current: unsafe { std::mem::zeroed() },
    }));
    open_dirs()
        .get_or_insert_with(HashSet::new)
        .insert(dir as usize);
    dir.cast()
}

export!(opendir(path: *const c_char) -> *mut DIR {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    match files::open_managed(libc::AT_FDCWD, path, flags, 0) {
        Ok(Ok(fd)) => match file(fd) {
            Some(file) => adopt(fd, file.handle),
            None => ptr::null_mut(),
        },
        Ok(Err(code)) => {
            set_errno(code);
            ptr::null_mut()
        }
        Err(redirected) => {
            let (_, path) = native_target(libc::AT_FDCWD, path, &redirected);
            next!(opendir(path => *const c_char) -> *mut DIR)
        }
    }
});

export!(fdopendir(fd: c_int) -> *mut DIR {
    match file(fd) {
        Some(file) if file.kind == Kind::Dir => adopt(fd, file.handle),
        Some(_) => {
            set_errno(libc::ENOTDIR);
            ptr::null_mut()
        }
        None => next!(fdopendir(fd => c_int) -> *mut DIR),
    }
});

unsafe fn advance(dir: &mut Dir) -> *mut dirent {
    let mut index = dir.position.wrapping_sub(dir.first);
    if index >= dir.page.len() as u64 {
        let request = Request::ReadDir {
            handle: dir.handle,
            position: dir.position,
        };
        let entries = match config().expect("a managed directory exists").call(&request) {
            Ok(reply) => match reply.response {
                Response::Entries(entries) => entries,
                _ => Vec::new(),
            },
            Err(code) => {
                set_errno(code);
                return ptr::null_mut();
            }
        };
        dir.page = entries;
        dir.first = dir.position;
        index = 0;
    }
    let Some(entry) = dir.page.get(index as usize) else {
        return ptr::null_mut();
    };
    dir.position += 1;
    let out = &mut dir.current;
    out.d_ino = entry.ino;
    out.d_off = dir.position as _;
    out.d_type = entry.kind.dirent();
    // Names have at most 255 bytes, which leaves room for the terminator.
    let count = entry.name.len().min(out.d_name.len() - 1);
    for (slot, byte) in out.d_name.iter_mut().zip(&entry.name[..count]) {
        *slot = *byte as c_char;
    }
    out.d_name[count] = 0;
    out.d_reclen = (ptr::addr_of!(out.d_name) as usize - ptr::from_ref(out) as usize + count + 1)
        .next_multiple_of(8) as _;
    out
}

export!(readdir | readdir64(dir: *mut DIR) -> *mut dirent {
    match ours(dir) {
        Some(dir) => advance(dir),
        None => next!(readdir64(dir => *mut DIR) -> *mut dirent),
    }
});
export!(closedir(dir: *mut DIR) -> c_int {
    if ours(dir).is_none() {
        return next!(closedir(dir => *mut DIR) -> c_int);
    }
    if let Some(open) = open_dirs().as_mut() {
        open.remove(&(dir as usize));
    }
    let dir = Box::from_raw(dir.cast::<Dir>());
    files::close(dir.fd)
});
export!(dirfd(dir: *mut DIR) -> c_int {
    match ours(dir) {
        Some(dir) => dir.fd,
        None => next!(dirfd(dir => *mut DIR) -> c_int),
    }
});
export!(telldir(dir: *mut DIR) -> c_long {
    match ours(dir) {
        Some(dir) => dir.position as c_long,
        None => next!(telldir(dir => *mut DIR) -> c_long),
    }
});

unsafe fn move_to(dir: &mut Dir, position: c_long) {
    dir.position = position.max(0) as u64;
    if position == 0 {
        // Rewinding takes a new snapshot.
        dir.page.clear();
    }
}

#[no_mangle]
pub unsafe extern "C" fn seekdir(dir: *mut DIR, position: c_long) {
    match ours(dir) {
        Some(dir) => move_to(dir, position),
        None => {
            let next = libc::dlsym(libc::RTLD_NEXT, c"seekdir".as_ptr());
            if !next.is_null() {
                let next: unsafe extern "C" fn(*mut DIR, c_long) = std::mem::transmute(next);
                next(dir, position);
            }
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rewinddir(dir: *mut DIR) {
    match ours(dir) {
        Some(dir) => move_to(dir, 0),
        None => {
            let next = libc::dlsym(libc::RTLD_NEXT, c"rewinddir".as_ptr());
            if !next.is_null() {
                let next: unsafe extern "C" fn(*mut DIR) = std::mem::transmute(next);
                next(dir);
            }
        }
    }
}

type Filter = Option<unsafe extern "C" fn(*const dirent) -> c_int>;
type Compare = Option<unsafe extern "C" fn(*const c_void, *const c_void) -> c_int>;

export!(scandir | scandir64(path: *const c_char, list: *mut *mut *mut dirent, filter: Filter, compare: Compare) -> c_int {
    if matches!(route(libc::AT_FDCWD, path), Route::Native) {
        return next!(scandir64(path => *const c_char, list => *mut *mut *mut dirent, filter => Filter, compare => Compare) -> c_int);
    }
    let dir = opendir(path);
    if dir.is_null() {
        return -1;
    }
    let mut found: Vec<*mut dirent> = Vec::new();
    loop {
        set_errno(0);
        let entry = readdir(dir);
        if entry.is_null() {
            break;
        }
        if filter.is_none_or(|filter| filter(entry) != 0) {
            // The caller frees each entry and the array.
            let copy = libc::malloc(std::mem::size_of::<dirent>()).cast::<dirent>();
            if copy.is_null() {
                break;
            }
            copy.copy_from_nonoverlapping(entry, 1);
            found.push(copy);
        }
    }
    let code = errno();
    closedir(dir);
    let bytes = found.len().max(1) * std::mem::size_of::<*mut dirent>();
    let array = libc::malloc(bytes).cast::<*mut dirent>();
    if code != 0 || array.is_null() {
        for entry in found {
            libc::free(entry.cast());
        }
        libc::free(array.cast());
        return fail(if code != 0 { code } else { libc::ENOMEM });
    }
    array.copy_from_nonoverlapping(found.as_ptr(), found.len());
    if let Some(compare) = compare {
        let size = std::mem::size_of::<*mut dirent>();
        libc::qsort(array.cast(), found.len(), size, Some(compare));
    }
    *list = array;
    set_errno(0);
    found.len() as c_int
});
