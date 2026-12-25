//! The call under directory streams, `glob`, `fts` and `scandir`.

use crate::state::*;
use libc::{c_int, c_void, dirent, off_t, size_t, ssize_t};
use s3afs::protocol::{Entry, Request, Response};
use std::{ffi::c_char, mem::offset_of, sync::PoisonError};

/// Where this process reads a directory. Unlike the offset of a file, it is not
/// shared with others that inherited the descriptor.
#[derive(Default)]
pub struct Listing {
    /// Index of the next entry in the gateway's snapshot.
    position: u64,
    page: Vec<Entry>,
    /// Index of the first entry in `page`.
    first: u64,
}

pub fn seek(file: &File, offset: off_t, whence: c_int) -> off_t {
    let mut listing = file.listing.lock().unwrap_or_else(PoisonError::into_inner);
    let target = match whence {
        libc::SEEK_SET => offset,
        libc::SEEK_CUR => listing.position as off_t + offset,
        _ => -1,
    };
    if target < 0 {
        return fail(libc::EINVAL);
    }
    if target == 0 {
        // Rewinding takes a new snapshot.
        listing.page.clear();
    }
    listing.position = target as u64;
    target
}

extern "C" {
    #[link_name = "__getdirentries64"]
    pub fn original(fd: c_int, into: *mut c_void, size: size_t, base: *mut off_t) -> ssize_t;
}

/// A buffer this large ends in flags that say if there is more to read.
const FLAGGED: usize = 1024;

pub unsafe extern "C" fn getdirentries64(
    fd: c_int,
    into: *mut c_void,
    size: size_t,
    base: *mut off_t,
) -> ssize_t {
    let Some(file) = file(fd) else {
        return original(fd, into, size, base);
    };
    let mut listing = file.listing.lock().unwrap_or_else(PoisonError::into_inner);
    let into = into.cast::<u8>();
    let room = if size >= FLAGGED {
        into.add(size - 4).cast::<u32>().write_unaligned(0);
        size - 4
    } else {
        size
    };
    if !base.is_null() {
        *base = listing.position as off_t;
    }
    let mut used = 0;
    loop {
        let index = listing.position.wrapping_sub(listing.first);
        if index >= listing.page.len() as u64 {
            if used > 0 {
                break;
            }
            let request = Request::ReadDir {
                handle: file.handle,
                position: listing.position,
            };
            let reply = match config().expect("a managed file exists").call(&request) {
                Ok(reply) => reply,
                Err(code) => return fail::<i64>(code) as ssize_t,
            };
            let Response::Entries(page) = reply.response else {
                return fail::<i64>(libc::EPROTO) as ssize_t;
            };
            if page.is_empty() {
                break;
            }
            listing.first = listing.position;
            listing.page = page;
            continue;
        }
        let entry = &listing.page[index as usize];
        let name = offset_of!(dirent, d_name);
        let length = (name + entry.name.len() + 1).next_multiple_of(8);
        if used + length > room {
            if used == 0 {
                return fail::<i64>(libc::EINVAL) as ssize_t;
            }
            break;
        }
        let out = into.add(used);
        // The caller's buffer may be shorter than a whole `dirent`.
        out.write_bytes(0, length);
        let field = |offset: usize| out.add(offset);
        field(offset_of!(dirent, d_ino))
            .cast::<u64>()
            .write_unaligned(entry.ino);
        field(offset_of!(dirent, d_seekoff))
            .cast::<u64>()
            .write_unaligned(listing.position + 1);
        field(offset_of!(dirent, d_reclen))
            .cast::<u16>()
            .write_unaligned(length as u16);
        field(offset_of!(dirent, d_namlen))
            .cast::<u16>()
            .write_unaligned(entry.name.len() as u16);
        field(offset_of!(dirent, d_type)).write(entry.kind.dirent());
        field(name)
            .cast::<c_char>()
            .copy_from_nonoverlapping(entry.name.as_ptr().cast(), entry.name.len());
        used += length;
        listing.position += 1;
    }
    used as ssize_t
}
