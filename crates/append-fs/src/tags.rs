//! Files in which macOS keeps extended attributes.
//!
//! Volumes have no extended attributes, so macOS puts those of `name` on a
//! mount in an AppleDouble file `._name`. It also tags nearly every file that a
//! program creates with an attribute of its own. Files for that tag alone would
//! double the number of files, break git repositories and show up on all other
//! hosts. They stay here instead: a gateway answers for them by name, but does
//! not list or store them, and forgets old ones. Such a file becomes part of the
//! volume as soon as it holds anything else.

use crate::{
    catalog::Catalog,
    model::*,
    ops::{fail, Cred, Errno, New, Op, Res, EXEC, WRITE},
    vfs::{attr, find, Fs},
    volume::now,
};
use bytes::Bytes;
use hashlink::LruCache;
use parking_lot::Mutex;
use s3afs::protocol::{Attr, Kind, SetAttr, SetTime};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

/// Inode numbers from here on belong to files in memory.
const FIRST: u64 = 1 << 62;
const PREFIX: &[u8] = b"._";
/// The tag says which app made a file. No other system can use it.
const TAG: &[u8] = b"com.apple.provenance\0";
const FILES: usize = 4096;
/// The system makes these files 4 KiB large.
const LARGEST: usize = 64 * 1024;
/// After a rename, macOS first tags the file under its old name.
const LATE: Duration = Duration::from_secs(60);

struct Tag {
    parent: u64,
    name: Vec<u8>,
    attr: Attr,
    data: Vec<u8>,
    /// The inode in the volume that took over.
    kept: Option<u64>,
}

struct Files {
    created: u64,
    by_ino: LruCache<u64, Tag>,
    by_name: HashMap<(u64, Vec<u8>), u64>,
    /// The old names of renamed files.
    moved: LruCache<(u64, Vec<u8>), Instant>,
}

impl Default for Files {
    fn default() -> Self {
        Self {
            created: 0,
            // Removing old files also has to remove their names.
            by_ino: LruCache::new_unbounded(),
            by_name: HashMap::new(),
            moved: LruCache::new(1024),
        }
    }
}

impl Files {
    fn get(&mut self, ino: u64) -> Res<&mut Tag> {
        self.by_ino.get_mut(&ino).ok_or(Errno(libc::ESTALE))
    }

    fn forget_name(&mut self, parent: u64, name: &[u8]) -> bool {
        self.by_name.remove(&(parent, name.to_vec())).is_some()
    }
}

#[derive(Default)]
pub(crate) struct Tags {
    files: Mutex<Files>,
    /// Held to write, so that a file moves to the volume only once.
    writing: tokio::sync::Mutex<()>,
}

fn time(set: Option<SetTime>, old: i64) -> i64 {
    match set {
        None => old,
        Some(SetTime::Now) => now(),
        Some(SetTime::At(time)) => time,
    }
}

impl Tags {
    fn kept(&self, ino: u64) -> Option<u64> {
        self.files.lock().get(ino).ok()?.kept
    }

    fn attr(&self, ino: u64) -> Res<Attr> {
        Ok(self.files.lock().get(ino)?.attr)
    }

    fn insert(&self, parent: u64, name: &[u8], cred: &Cred, dir: &Attr, mode: u32) -> Attr {
        let mut files = self.files.lock();
        let time = now();
        let inherits = dir.mode & 0o2000 != 0;
        let attr = Attr {
            ino: FIRST + files.created,
            kind: Kind::File,
            rdev: 0,
            mode: mode & 0o777,
            uid: cred.uid,
            gid: if inherits { dir.gid } else { cred.gid },
            nlink: 1,
            size: 0,
            atime: time,
            mtime: time,
            ctime: time,
            version: 0,
        };
        files.created += 1;
        let tag = Tag {
            parent,
            name: name.to_vec(),
            attr,
            data: Vec::new(),
            kept: None,
        };
        files.by_ino.insert(attr.ino, tag);
        files.by_name.insert((parent, name.to_vec()), attr.ino);
        if files.by_ino.len() > FILES {
            if let Some((ino, old)) = files.by_ino.remove_lru() {
                let name = (old.parent, old.name);
                if files.by_name.get(&name) == Some(&ino) {
                    files.by_name.remove(&name);
                }
            }
        }
        attr
    }

    fn set(&self, cred: &Cred, ino: u64, set: SetAttr, writable: bool) -> Res<Attr> {
        let mut files = self.files.lock();
        let tag = files.get(ino)?;
        let owner = cred.privileged() || cred.uid == tag.attr.uid;
        if let Some(size) = set.size {
            if !writable {
                cred.check(&tag.attr, WRITE)?;
            }
            let size = usize::try_from(size).ok().filter(|size| *size <= LARGEST);
            tag.data.resize(size.ok_or(Errno(libc::EFBIG))?, 0);
        }
        let attr = &mut tag.attr;
        let moves = set.uid.is_some_and(|uid| uid != attr.uid)
            || set
                .gid
                .is_some_and(|gid| gid != attr.gid && !cred.member(gid));
        if set.mode.is_some() && !owner || moves && !cred.privileged() {
            return fail(libc::EPERM);
        }
        attr.mode = set.mode.map_or(attr.mode, |mode| mode & 0o777);
        attr.uid = set.uid.unwrap_or(attr.uid);
        attr.gid = set.gid.unwrap_or(attr.gid);
        attr.atime = time(set.atime, attr.atime);
        attr.mtime = time(set.mtime, attr.mtime);
        attr.ctime = now();
        attr.size = tag.data.len() as u64;
        attr.version += 1;
        Ok(*attr)
    }
}

impl Fs {
    /// The inode of the volume behind this one, or `None` for a file in memory.
    pub(crate) fn stored(&self, ino: u64) -> Option<u64> {
        match &self.tags {
            Some(tags) if ino >= FIRST => tags.kept(ino),
            _ => Some(ino),
        }
    }

    fn tags(&self) -> Res<&Tags> {
        self.tags.as_deref().ok_or(Errno(libc::ESTALE))
    }

    pub(crate) fn tag_attr(&self, ino: u64) -> Res<Attr> {
        self.tags()?.attr(ino)
    }

    pub(crate) fn set_tag_attr(
        &self,
        cred: &Cred,
        ino: u64,
        set: SetAttr,
        writable: bool,
    ) -> Res<Attr> {
        self.tags()?.set(cred, ino, set, writable)
    }

    /// Whether macOS would keep the attributes of a known file under a name.
    fn describes(&self, catalog: &Catalog, parent: u64, name: &[u8]) -> bool {
        let of = match name.strip_prefix(PREFIX) {
            None | Some(b"") => return false,
            Some(b".") => return true,
            Some(of) => of,
        };
        let moved = || {
            let files = &self.tags.as_ref()?.files;
            let since = *files.lock().moved.get(&(parent, of.to_vec()))?;
            Some(since.elapsed() < LATE)
        };
        matches!(find(catalog, parent, of), Ok(Some(_))) || moved().unwrap_or(false)
    }

    pub(crate) fn note_move(&self, parent: u64, name: &[u8]) {
        if let Some(tags) = &self.tags {
            let old = (parent, name.to_vec());
            tags.files.lock().moved.insert(old, Instant::now());
        }
    }

    /// Look up a name that the volume does not have.
    pub(crate) fn find_tag(&self, catalog: &Catalog, parent: u64, name: &[u8]) -> Option<Attr> {
        let tags = self.tags.as_ref()?;
        if !name.starts_with(PREFIX) {
            return None;
        }
        let ino = *tags.files.lock().by_name.get(&(parent, name.to_vec()))?;
        if !self.describes(catalog, parent, name) {
            self.forget_tag(parent, name);
            return None;
        }
        tags.attr(ino).ok()
    }

    pub(crate) fn forget_tag(&self, parent: u64, name: &[u8]) -> bool {
        match &self.tags {
            Some(tags) if name.starts_with(PREFIX) => tags.files.lock().forget_name(parent, name),
            _ => false,
        }
    }

    /// Create a file in memory if a mount asks for one that macOS would keep
    /// attributes in.
    pub(crate) async fn create_tag(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        mode: u32,
        exclusive: bool,
    ) -> Res<Option<Attr>> {
        let Some(tags) = self.tags.as_ref().filter(|_| name.starts_with(PREFIX)) else {
            return Ok(None);
        };
        self.volume.refresh_for(&[parent]).await?;
        let state = self.volume.state();
        if name.len() > MAX_NAME
            || !self.describes(&state.catalog, parent, name)
            || find(&state.catalog, parent, name)?.is_some()
        {
            return Ok(None);
        }
        if let Some(attr) = self.find_tag(&state.catalog, parent, name) {
            return if exclusive {
                fail(libc::EEXIST)
            } else {
                Ok(Some(attr))
            };
        }
        let dir = attr(&state.catalog, parent)?;
        cred.check(&dir, WRITE | EXEC)?;
        Ok(Some(tags.insert(parent, name, cred, &dir, mode)))
    }

    pub(crate) fn read_tag(&self, ino: u64, offset: u64, len: usize) -> Res<Bytes> {
        let mut files = self.tags()?.files.lock();
        let data = &files.get(ino)?.data;
        let start = usize::try_from(offset).map_or(data.len(), |at| at.min(data.len()));
        let end = start.saturating_add(len).min(data.len());
        Ok(Bytes::copy_from_slice(&data[start..end]))
    }

    /// Write to a file in memory. Returns the inode that has to take the write
    /// if the file now belongs in the volume.
    pub(crate) async fn write_tag(
        &self,
        ino: u64,
        at: Option<u64>,
        data: &[u8],
    ) -> Res<Result<(u64, u64), u64>> {
        let tags = self.tags()?;
        let _writing = tags.writing.lock().await;
        let (parent, name, attr, old) = {
            let mut files = tags.files.lock();
            let tag = files.get(ino)?;
            if let Some(kept) = tag.kept {
                return Ok(Err(kept));
            }
            let start = at.unwrap_or(tag.attr.size);
            let end = start.saturating_add(data.len() as u64);
            if end <= LARGEST as u64 {
                let (from, to) = (start as usize, end as usize);
                let mut new = tag.data.clone();
                new.resize(new.len().max(to), 0);
                new[from..to].copy_from_slice(data);
                if only_tagged(&new) {
                    tag.attr.size = new.len() as u64;
                    tag.attr.mtime = now();
                    tag.attr.ctime = tag.attr.mtime;
                    tag.attr.version += 1;
                    tag.data = new;
                    return Ok(Ok((start, data.len() as u64)));
                }
            }
            let old = Bytes::copy_from_slice(&tag.data);
            (tag.parent, tag.name.clone(), tag.attr, old)
        };
        let kept = self.store_tag(parent, &name, &attr, old).await?;
        let mut files = tags.files.lock();
        files.forget_name(parent, &name);
        files.get(ino)?.kept = Some(kept);
        Ok(Err(kept))
    }

    async fn store_tag(&self, parent: u64, name: &[u8], attr: &Attr, data: Bytes) -> Res<u64> {
        // Whoever made the file was allowed to.
        let root = Cred::root();
        let new = self.create(&root, parent, name, New::File, attr.mode);
        let ino = new.await?.ino;
        let set = SetAttr {
            uid: Some(attr.uid),
            gid: Some(attr.gid),
            ..SetAttr::default()
        };
        let filled = async {
            self.setattr(&root, ino, set, true, None).await?;
            let options = crate::data::WriteOptions {
                lease: self.volume.lease(),
                ..crate::data::WriteOptions::at(0)
            };
            self.volume.write(ino, data, options).await
        };
        if let Err(error) = filled.await {
            let op = Op::Unlink {
                cred: root.clone(),
                parent,
                name: name.to_vec(),
                dir: false,
            };
            let _ = self.volume.submit(op).await;
            return Err(error);
        }
        Ok(ino)
    }
}

/// Whether an AppleDouble file holds nothing but the tag, as far as it has been
/// written.
fn only_tagged(data: &[u8]) -> bool {
    const FINDER_INFO: u32 = 9;
    const RESOURCES: u32 = 2;
    const ATTRIBUTES: u32 = u32::from_be_bytes(*b"ATTR");
    /// The size of a resource fork without resources.
    const NO_RESOURCES: u32 = 286;
    let byte = |at: usize| data.get(at).copied().unwrap_or(0);
    let short = |at| u16::from_be_bytes([byte(at), byte(at + 1)]);
    let word = |at| u32::from(short(at)) << 16 | u32::from(short(at + 2));
    match word(0) {
        0x0005_1607 => {}
        first => return first == 0,
    }
    (0..usize::from(short(24))).all(|index| {
        let entry = 26 + 12 * index;
        let (start, length) = (word(entry + 4) as usize, word(entry + 8));
        match word(entry) {
            0 => true,
            RESOURCES => length <= NO_RESOURCES,
            FINDER_INFO => {
                // The attributes follow after two bytes of padding.
                let info = (start..start + 32).all(|at| byte(at) == 0);
                let header = start + 34;
                let mut at = header + 36;
                let attributes = length > 32 && word(header) != 0;
                info && (!attributes
                    || word(header) == ATTRIBUTES
                        && (0..short(header + 34)).all(|_| {
                            let length = usize::from(byte(at + 10));
                            let name = at + 11..at + 11 + length;
                            at += (11 + length).next_multiple_of(4);
                            // The rest comes with a later write.
                            data.get(name).is_none_or(|name| name == TAG || length == 0)
                        }))
            }
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apple_double(names: &[&str], resources: u32) -> Vec<u8> {
        let mut file = vec![0; 4096];
        file[..8].copy_from_slice(&[0, 5, 0x16, 7, 0, 2, 0, 0]);
        file[25] = 2;
        for (at, word) in [
            (26, 9),
            (30, 50),
            (34, 3760),
            (38, 2),
            (42, 3810),
            (46, resources),
        ] {
            file[at..at + 4].copy_from_slice(&u32::to_be_bytes(word));
        }
        file[84..88].copy_from_slice(b"ATTR");
        file[119] = names.len() as u8;
        let mut at = 120;
        for name in names {
            file[at + 10] = name.len() as u8 + 1;
            file[at + 11..][..name.len()].copy_from_slice(name.as_bytes());
            at += (12 + name.len()).next_multiple_of(4);
        }
        file
    }

    #[test]
    fn only_the_tag_of_the_system_is_dropped() {
        let tag = "com.apple.provenance";
        let mut tagged = apple_double(&[tag], 286);
        for end in std::iter::once(0).chain(120..tagged.len()) {
            assert!(only_tagged(&tagged[..end]), "{end} bytes");
        }
        assert!(only_tagged(&apple_double(&[], 0)));
        assert!(!only_tagged(&apple_double(&[tag, "user.tag"], 286)));
        assert!(!only_tagged(&apple_double(
            &["com.apple.quarantine", tag],
            286
        )));
        assert!(!only_tagged(&apple_double(&[tag], 287)));
        assert!(!only_tagged(b"text of another program"));
        tagged[55] = 1;
        assert!(!only_tagged(&tagged), "Finder information");
    }
}
