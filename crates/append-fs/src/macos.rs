//! What macOS leaves to a filesystem.

use hashlink::LruCache;
use parking_lot::Mutex;
use std::{
    ffi::{c_char, c_int},
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

/// How long to rely on what the directory service said of a user.
const KNOWN: Duration = Duration::from_secs(60);

type Known = LruCache<(u32, u32), (Instant, Arc<[u32]>)>;
static GROUPS: LazyLock<Mutex<Known>> = LazyLock::new(|| Mutex::new(LruCache::new(256)));

/// The groups that a user of this machine belongs to besides `gid`. A mount's
/// requests name only that one.
pub fn groups(uid: u32, gid: u32) -> Arc<[u32]> {
    if let Some((since, groups)) = GROUPS.lock().get(&(uid, gid)) {
        if since.elapsed() < KNOWN {
            return groups.clone();
        }
    }
    let groups: Arc<[u32]> = look_up(uid, gid).into();
    let entry = (Instant::now(), groups.clone());
    GROUPS.lock().insert((uid, gid), entry);
    groups
}

fn look_up(uid: u32, gid: u32) -> Vec<u32> {
    let mut entry = std::mem::MaybeUninit::<libc::passwd>::zeroed();
    let mut names = vec![0 as c_char; 4096];
    let mut found = std::ptr::null_mut();
    let mut groups = vec![0 as c_int; 256];
    let mut count = groups.len() as c_int;
    // SAFETY: every buffer has the size given, and `entry` is only read once
    // the call has filled it in.
    unsafe {
        let into = names.as_mut_ptr();
        if libc::getpwuid_r(uid, entry.as_mut_ptr(), into, names.len(), &mut found) != 0
            || found.is_null()
        {
            return Vec::new();
        }
        // It returns -1 if there are more, with those that fit.
        let name = (*found).pw_name;
        libc::getgrouplist(name, gid as c_int, groups.as_mut_ptr(), &mut count);
    }
    groups.truncate(count.max(0) as usize);
    groups.into_iter().map(|group| group as u32).collect()
}
