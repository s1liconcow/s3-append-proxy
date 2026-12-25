//! Path resolution, open files and attribute access shared by every frontend.

use crate::{
    catalog::Catalog,
    data::{Stream, WriteOptions},
    model::*,
    ops::{conflict, fail, Cred, Errno, New, Op, Out, Res, EXEC, READ, WRITE},
    tags::Tags,
    volume::Volume,
};
use bytes::Bytes;
use parking_lot::Mutex;
use s3afs::protocol::{Attr, Entry, Kind, Lock, LockKind, SetAttr, StatFs};
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc,
    },
    time::Duration,
};

const MAX_LINKS: usize = 40;

/// The result of walking a path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Walk {
    Found(Place),
    /// The path leaves the volume. An absolute path restarts at the process
    /// root. A relative one starts at the parent of the volume root.
    Outside(Vec<u8>),
}

/// Where a walk may go.
#[derive(Clone, Copy, Debug, Default)]
pub struct Scope {
    /// Answer `Outside` for a path that leaves the volume, and do not restart
    /// at the volume root.
    pub linux: bool,
    /// Refuse to leave the starting directory, like `RESOLVE_BENEATH`.
    pub beneath: bool,
    /// Refuse to follow symlinks, like `RESOLVE_NO_SYMLINKS`.
    pub no_symlinks: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub parent: u64,
    /// Absent when the path ends in `.`, `..` or the root.
    pub name: Option<Vec<u8>>,
    pub node: Option<(u64, Kind)>,
    /// The path had a trailing slash.
    pub dir: bool,
}

impl Place {
    pub fn ino(&self) -> Res<u64> {
        match self.node {
            Some((_, kind)) if self.dir && kind != Kind::Dir => fail(libc::ENOTDIR),
            Some((ino, _)) => Ok(ino),
            None => fail(libc::ENOENT),
        }
    }

    /// The directory and name to change. `missing` is the error for a path
    /// that names no entry, such as the root.
    pub fn entry(self, missing: i32) -> Res<(u64, Vec<u8>)> {
        self.name
            .map(|name| (self.parent, name))
            .ok_or(Errno(missing))
    }
}

pub(crate) fn attr(catalog: &Catalog, ino: u64) -> Res<Attr> {
    let value = catalog.get(&inode_key(ino)).ok_or(Errno(libc::ESTALE))?;
    Ok(decode::<Inode>(value)?.attr(ino))
}

pub(crate) fn find(catalog: &Catalog, parent: u64, name: &[u8]) -> Res<Option<(u64, Kind)>> {
    Ok(match catalog.get(&dentry_key(parent, name)) {
        Some(value) => Some(decode_dentry(value)?),
        None => None,
    })
}

fn walk(
    catalog: &Catalog,
    cred: &Cred,
    base: u64,
    path: &[u8],
    follow: bool,
    scope: Scope,
) -> Res<Walk> {
    if path.is_empty() {
        return fail(libc::ENOENT);
    }
    if path.len() > MAX_PATH {
        return fail(libc::ENAMETOOLONG);
    }
    if scope.beneath && path[0] == b'/' {
        return fail(libc::EXDEV);
    }
    let split = |path: &[u8]| -> VecDeque<Vec<u8>> {
        path.split(|byte| *byte == b'/')
            .filter(|name| !name.is_empty())
            .map(<[u8]>::to_vec)
            .collect()
    };
    let mut dir = path.ends_with(b"/");
    let mut pending = split(path);
    let mut place = Place {
        parent: if path[0] == b'/' { ROOT } else { base },
        name: None,
        node: None,
        dir: false,
    };
    let mut links = 0;
    let here = |ino| -> Res<Place> {
        let attr = attr(catalog, ino)?;
        Ok(Place {
            parent: ino,
            name: None,
            node: Some((ino, attr.kind)),
            dir: false,
        })
    };
    place = here(place.parent)?;
    while let Some(name) = pending.pop_front() {
        let current = place.node.ok_or(Errno(libc::ENOENT))?.0;
        let attr = attr(catalog, current)?;
        if attr.kind != Kind::Dir {
            return fail(libc::ENOTDIR);
        }
        cred.check(&attr, EXEC)?;
        if name.len() > MAX_NAME {
            return fail(libc::ENAMETOOLONG);
        }
        if name == b"." {
            place = here(current)?;
            continue;
        }
        if name == b".." {
            if scope.beneath && current == base {
                return fail(libc::EXDEV);
            }
            if current == ROOT && scope.linux {
                let rest = pending.make_contiguous().join(&b'/');
                return Ok(Walk::Outside(if rest.is_empty() {
                    b".".to_vec()
                } else {
                    rest
                }));
            }
            let value = catalog
                .get(&inode_key(current))
                .ok_or(Errno(libc::ESTALE))?;
            place = here(decode::<Inode>(value)?.parent)?;
            continue;
        }
        let node = find(catalog, current, &name)?;
        if let Some((ino, Kind::Symlink)) = node {
            if !pending.is_empty() || follow || dir {
                links += 1;
                if links > MAX_LINKS || scope.no_symlinks {
                    return fail(libc::ELOOP);
                }
                let value = catalog.get(&inode_key(ino)).ok_or(Errno(libc::EIO))?;
                let target = decode::<Inode>(value)?.symlink;
                dir |= pending.is_empty() && target.ends_with(b"/");
                if target[0] == b'/' {
                    if scope.beneath {
                        return fail(libc::EXDEV);
                    }
                    if scope.linux {
                        let mut path = target;
                        for name in &pending {
                            path.push(b'/');
                            path.extend_from_slice(name);
                        }
                        return Ok(Walk::Outside(path));
                    }
                    place = here(ROOT)?;
                } else {
                    place = here(current)?;
                }
                for name in split(&target).into_iter().rev() {
                    pending.push_front(name);
                }
                continue;
            }
        }
        place = Place {
            parent: current,
            name: Some(name),
            node,
            dir: false,
        };
    }
    place.dir = dir;
    Ok(Walk::Found(place))
}

/// Cheap access to a volume for frontends.
#[derive(Clone)]
pub struct Fs {
    pub volume: Arc<Volume>,
    pub(crate) tags: Option<Arc<Tags>>,
}

impl Fs {
    pub fn new(volume: Arc<Volume>) -> Self {
        let tags = (!volume.options.keep_tags).then(Arc::default);
        Self { volume, tags }
    }

    pub async fn walk(
        &self,
        cred: &Cred,
        base: u64,
        path: &[u8],
        follow: bool,
        scope: Scope,
    ) -> Res<Walk> {
        self.volume.refresh().await?;
        walk(
            &self.volume.state().catalog,
            cred,
            base,
            path,
            follow,
            scope,
        )
    }

    pub async fn lookup(&self, cred: &Cred, parent: u64, name: &[u8]) -> Res<Attr> {
        Ok(self.find(cred, parent, name, false).await?.0)
    }

    /// Look up a name for the kernel, and say how long it may keep the
    /// attributes.
    pub(crate) async fn lookup_lent(&self, parent: u64, name: &[u8]) -> Res<(Attr, Duration)> {
        self.find(&Cred::root(), parent, name, true).await
    }

    async fn find(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        lend: bool,
    ) -> Res<(Attr, Duration)> {
        if name.len() > MAX_NAME {
            return fail(libc::ENAMETOOLONG);
        }
        let mut inodes = vec![parent];
        loop {
            self.volume.refresh_for(&inodes).await?;
            match self.entry(cred, parent, name, &inodes, lend)? {
                Found::Attr(attr, lent) => return Ok((attr, lent)),
                Found::Dirty(ino) => return Ok((self.getattr(ino).await?, Duration::ZERO)),
                Found::Changing(ino) => inodes.push(ino),
            }
        }
    }

    /// Look up a name in the replica, which is fresh for `inodes`.
    fn entry(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        inodes: &[u64],
        lend: bool,
    ) -> Res<Found> {
        let state = self.volume.state();
        let dir = attr(&state.catalog, parent)?;
        // The kernel asks for `.` of any inode to turn a file handle into a file.
        if !(lend && name == b".") {
            if dir.kind != Kind::Dir {
                return fail(libc::ENOTDIR);
            }
            cred.check(&dir, EXEC)?;
        }
        let ino = match name {
            b"." => parent,
            b".." => {
                let value = state
                    .catalog
                    .get(&inode_key(parent))
                    .ok_or(Errno(libc::ESTALE))?;
                decode::<Inode>(value)?.parent
            }
            _ => match find(&state.catalog, parent, name)? {
                Some((ino, _)) => ino,
                None => {
                    let tag = self.find_tag(&state.catalog, parent, name);
                    let tag = tag.ok_or(Errno(libc::ENOENT))?;
                    return Ok(Found::Attr(tag, Duration::ZERO));
                }
            },
        };
        if self.volume.is_dirty(ino) {
            return Ok(Found::Dirty(ino));
        }
        if !inodes.contains(&ino) && self.volume.changing(&[ino]) {
            return Ok(Found::Changing(ino));
        }
        let time = if lend {
            self.volume.lend(&state, ino)
        } else {
            Duration::ZERO
        };
        Ok(Found::Attr(attr(&state.catalog, ino)?, time))
    }

    pub async fn getattr(&self, ino: u64) -> Res<Attr> {
        if let Some(ino) = self.stored(ino) {
            self.volume.observe(ino).await?;
        }
        self.cached_attr(ino)
    }

    /// Like `getattr`, with how long the kernel may keep the result.
    pub(crate) async fn getattr_lent(&self, ino: u64) -> Res<(Attr, Duration)> {
        if self.stored(ino) != Some(ino) {
            return Ok((self.getattr(ino).await?, Duration::ZERO));
        }
        self.volume.observe(ino).await?;
        let state = self.volume.state();
        let time = self.volume.lend(&state, ino);
        Ok((attr(&state.catalog, ino)?, time))
    }

    /// Attributes at the current replica position, without a freshness check.
    pub fn cached_attr(&self, ino: u64) -> Res<Attr> {
        let Some(stored) = self.stored(ino) else {
            return self.tag_attr(ino);
        };
        let attr = attr(&self.volume.state().catalog, stored)?;
        Ok(Attr { ino, ..attr })
    }

    pub async fn readlink(&self, ino: u64) -> Res<Vec<u8>> {
        self.volume.refresh().await?;
        let state = self.volume.state();
        let value = state
            .catalog
            .get(&inode_key(ino))
            .ok_or(Errno(libc::ESTALE))?;
        let inode: Inode = decode(value)?;
        if inode.kind != Kind::Symlink {
            return fail(libc::EINVAL);
        }
        Ok(inode.symlink)
    }

    /// Every entry of a directory at one revision, including `.` and `..`.
    pub async fn list(&self, ino: u64) -> Res<Vec<Entry>> {
        self.volume.refresh().await?;
        let state = self.volume.state();
        let value = state
            .catalog
            .get(&inode_key(ino))
            .ok_or(Errno(libc::ESTALE))?;
        let dir: Inode = decode(value)?;
        if dir.kind != Kind::Dir {
            return fail(libc::ENOTDIR);
        }
        let dot = |ino, name: &[u8]| Entry {
            ino,
            kind: Kind::Dir,
            name: name.to_vec(),
        };
        let mut entries = vec![dot(ino, b"."), dot(dir.parent, b"..")];
        let (low, high) = dentries(ino);
        for (key, value) in state.catalog.range(&low, &high) {
            let (ino, kind) = decode_dentry(value)?;
            entries.push(Entry {
                ino,
                kind,
                name: dentry_name(key).to_vec(),
            });
        }
        Ok(entries)
    }

    /// The path of a directory from the volume root.
    pub async fn dir_path(&self, mut ino: u64) -> Res<Vec<u8>> {
        self.volume.refresh().await?;
        let state = self.volume.state();
        let mut names = Vec::new();
        while ino != ROOT {
            let value = state
                .catalog
                .get(&inode_key(ino))
                .ok_or(Errno(libc::ENOENT))?;
            let parent = decode::<Inode>(value)?.parent;
            let (low, high) = dentries(parent);
            let name = state
                .catalog
                .range(&low, &high)
                .find(|(_, value)| decode_dentry(value).is_ok_and(|(child, _)| child == ino))
                .map(|(key, _)| dentry_name(key).to_vec())
                .ok_or(Errno(libc::ENOENT))?;
            names.push(name);
            ino = parent;
        }
        let mut path = Vec::new();
        for name in names.iter().rev() {
            path.push(b'/');
            path.extend_from_slice(name);
        }
        if path.is_empty() {
            path.push(b'/');
        }
        Ok(path)
    }

    pub async fn statfs(&self) -> Res<StatFs> {
        self.volume.refresh().await?;
        let state = self.volume.state();
        let value = state.catalog.get(&control_key()).ok_or(Errno(libc::EIO))?;
        let control: Control = decode(value)?;
        Ok(StatFs {
            capacity: self.volume.format.max_bytes,
            used: control.bytes,
            max_inodes: self.volume.format.max_inodes,
            inodes: control.inodes,
        })
    }

    async fn node(&self, op: Op) -> Res<(Attr, bool)> {
        match self.volume.submit(op).await? {
            Out::Node(attr, created) => Ok((attr, created)),
            _ => fail(libc::EIO),
        }
    }

    pub async fn create(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        new: New,
        mode: u32,
    ) -> Res<Attr> {
        let op = Op::Create {
            cred: cred.clone(),
            parent,
            name: name.to_vec(),
            new,
            mode,
            exclusive: true,
            truncate: false,
        };
        Ok(self.node(op).await?.0)
    }

    pub async fn link(&self, cred: &Cred, ino: u64, parent: u64, name: &[u8]) -> Res<Attr> {
        let op = Op::Link {
            cred: cred.clone(),
            ino,
            parent,
            name: name.to_vec(),
        };
        Ok(self.node(op).await?.0)
    }

    pub async fn unlink(&self, cred: &Cred, parent: u64, name: &[u8], dir: bool) -> Res<()> {
        let tag = self.forget_tag(parent, name);
        let op = Op::Unlink {
            cred: cred.clone(),
            parent,
            name: name.to_vec(),
            dir,
        };
        match self.volume.submit(op).await {
            Err(Errno(libc::ENOENT)) if tag => Ok(()),
            result => result.map(|_| ()),
        }
    }

    pub async fn rename(
        &self,
        cred: &Cred,
        from: (u64, &[u8]),
        to: (u64, &[u8]),
        noreplace: bool,
    ) -> Res<()> {
        let tag = self.forget_tag(from.0, from.1);
        self.forget_tag(to.0, to.1);
        self.note_move(from.0, from.1);
        let op = Op::Rename {
            cred: cred.clone(),
            from: (from.0, from.1.to_vec()),
            to: (to.0, to.1.to_vec()),
            noreplace,
        };
        match self.volume.submit(op).await {
            // The new name must not keep the attributes of a replaced file.
            Err(Errno(libc::ENOENT)) if tag => match self.unlink(cred, to.0, to.1, false).await {
                Err(Errno(libc::ENOENT)) => Ok(()),
                result => result,
            },
            result => result.map(|_| ()),
        }
    }

    pub async fn setattr(
        &self,
        cred: &Cred,
        ino: u64,
        set: SetAttr,
        writable: bool,
        guard: Option<i64>,
    ) -> Res<Attr> {
        let Some(stored) = self.stored(ino) else {
            return self.set_tag_attr(cred, ino, set, writable);
        };
        self.volume.flush(stored).await?;
        let op = Op::SetAttr {
            cred: cred.clone(),
            ino: stored,
            set,
            writable,
            guard,
        };
        let attr = self.node(op).await?.0;
        Ok(Attr { ino, ..attr })
    }

    pub async fn read(
        &self,
        ino: u64,
        offset: u64,
        len: usize,
        stream: Option<&Stream>,
    ) -> Res<Bytes> {
        match self.stored(ino) {
            Some(ino) => self.volume.read(ino, offset, len, stream).await,
            None => self.read_tag(ino, offset, len),
        }
    }

    pub async fn write(&self, ino: u64, data: Bytes, options: WriteOptions) -> Res<(u64, u64)> {
        let stored = match self.stored(ino) {
            Some(ino) => ino,
            None => match self.write_tag(ino, options.at, &data).await? {
                Ok(written) => return Ok(written),
                Err(stored) => stored,
            },
        };
        self.volume.write(stored, data, options).await
    }

    /// Wait until earlier writes are durable.
    pub async fn flush(&self, ino: u64) -> Res<()> {
        match self.stored(ino) {
            Some(ino) => self.volume.flush(ino).await,
            None => Ok(()),
        }
    }

    /// Open an existing inode. The handle keeps its contents after unlinking.
    pub async fn open(&self, cred: &Cred, ino: u64, flags: i32) -> Res<Arc<Handle>> {
        self.join().await?;
        let mut handle = Handle::new(self, ino, flags);
        handle.attr = self.getattr(ino).await?;
        // Without a name, it can be reached through a descriptor that is open here.
        if handle.attr.nlink == 0 && !handle.shared {
            return fail(libc::ENOENT);
        }
        handle.check(cred, flags)?;
        if flags & libc::O_TRUNC != 0 && handle.attr.kind == Kind::File {
            let set = SetAttr {
                size: Some(0),
                ..SetAttr::default()
            };
            handle.attr = self.setattr(cred, ino, set, false, None).await?;
        }
        Ok(Arc::new(handle))
    }

    /// Create and open a file for a mount, where some hold attributes.
    pub async fn open_new(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        flags: i32,
        mode: u32,
    ) -> Res<Arc<Handle>> {
        let exclusive = flags & libc::O_EXCL != 0;
        match self.create_tag(cred, parent, name, mode, exclusive).await? {
            Some(tag) => self.open(cred, tag.ino, flags & !libc::O_CREAT).await,
            None => {
                let flags = flags | libc::O_CREAT;
                self.open_name(cred, parent, name, flags, mode).await
            }
        }
    }

    /// Open a name, creating a regular file if `O_CREAT` is set.
    pub async fn open_name(
        &self,
        cred: &Cred,
        parent: u64,
        name: &[u8],
        flags: i32,
        mode: u32,
    ) -> Res<Arc<Handle>> {
        if flags & libc::O_CREAT == 0 {
            let attr = self.lookup(cred, parent, name).await?;
            return self.open(cred, attr.ino, flags).await;
        }
        self.join().await?;
        // Losing a race against unlink after the lookup starts over.
        for _ in 0..16 {
            let op = Op::Create {
                cred: cred.clone(),
                parent,
                name: name.to_vec(),
                new: New::File,
                mode,
                exclusive: flags & libc::O_EXCL != 0,
                truncate: flags & libc::O_TRUNC != 0,
            };
            let (attr, created) = self.node(op).await?;
            let mut handle = Handle::new(self, attr.ino, flags & !libc::O_TRUNC);
            handle.attr = attr;
            if !created {
                match attr.kind {
                    Kind::Dir => return fail(libc::EISDIR),
                    Kind::Symlink => return fail(libc::ELOOP),
                    _ => handle.check(cred, flags)?,
                }
                if self.volume.is_dirty(attr.ino) {
                    handle.attr = self.getattr(attr.ino).await?;
                }
            }
            // The file was not yet marked open while it was being created.
            if self.cached_attr(attr.ino).is_ok_and(|attr| attr.nlink > 0) {
                return Ok(Arc::new(handle));
            }
        }
        fail(libc::ENOENT)
    }

    /// Rejoin after another gateway fenced this one.
    async fn join(&self) -> Res<()> {
        if !self.volume.registered() {
            self.volume.submit(Op::Renew).await?;
        }
        Ok(())
    }

    /// Report a conflicting lock, if any.
    pub async fn get_lock(&self, ino: u64, lock: &Lock) -> Res<Option<Lock>> {
        let Some(ino) = self.stored(ino) else {
            return Ok(None);
        };
        self.volume.refresh().await?;
        let state = self.volume.state();
        let held = match state.catalog.get(&locks_key(ino)) {
            Some(value) => decode(value)?,
            None => vec![],
        };
        Ok(conflict(&held, self.volume.session, lock))
    }

    /// Apply a lock request. A blocked request waits without holding anything,
    /// so dropping the future cancels it.
    pub async fn lock(&self, ino: u64, lock: Lock, wait: bool, lease: u64) -> Res<()> {
        if lock.start >= lock.end {
            return fail(libc::EINVAL);
        }
        // The system that made a file in memory orders its own users.
        let Some(ino) = self.stored(ino) else {
            return Ok(());
        };
        if lock.kind == LockKind::Unlock {
            // Most files are never locked, so avoid committing for them.
            let state = self.volume.state();
            if state.catalog.get(&locks_key(ino)).is_none() {
                return Ok(());
            }
        }
        let mut changes = self.volume.revisions.subscribe();
        let mut pause = Duration::from_millis(5);
        loop {
            changes.mark_unchanged();
            let outcome = self.volume.enqueue(Op::Lock { ino, lock }, lease)?;
            // Finish even if the caller gives up, then undo what it won.
            let mut guard = Undo {
                fs: self,
                ino,
                lock,
                lease,
                armed: lock.kind != LockKind::Unlock,
            };
            let outcome = outcome.await.map_err(|_| Errno(libc::EIO))?;
            guard.armed = false;
            match outcome? {
                Out::Conflict(_) if !wait => return fail(libc::EAGAIN),
                Out::Conflict(_) => {}
                _ => return Ok(()),
            }
            // Wake on local commits, and poll for those of other gateways.
            loop {
                let changed = tokio::time::timeout(pause, changes.changed()).await;
                pause = (pause * 2).min(Duration::from_millis(100));
                if changed.is_err() {
                    self.volume.refresh().await?;
                }
                if self.get_lock(ino, &lock).await?.is_none() {
                    break;
                }
            }
        }
    }

    /// Drop every lock of an owner on a file.
    pub async fn unlock(
        &self,
        ino: u64,
        class: s3afs::protocol::LockClass,
        owner: u64,
        lease: u64,
    ) {
        let lock = Lock {
            class,
            kind: LockKind::Unlock,
            owner,
            start: 0,
            end: u64::MAX,
            pid: 0,
        };
        let _ = self.lock(ino, lock, false, lease).await;
    }
}

/// What a name in the replica leads to.
enum Found {
    /// The attributes, and how long the kernel may keep them.
    Attr(Attr, Duration),
    /// This inode has buffered writes.
    Dirty(u64),
    /// This inode is about to change, and others may already see that.
    Changing(u64),
}

struct Undo<'a> {
    fs: &'a Fs,
    ino: u64,
    lock: Lock,
    lease: u64,
    armed: bool,
}

impl Drop for Undo<'_> {
    fn drop(&mut self) {
        if self.armed {
            let lock = Lock {
                kind: LockKind::Unlock,
                ..self.lock
            };
            let _ = self.fs.volume.enqueue(
                Op::Lock {
                    ino: self.ino,
                    lock,
                },
                self.lease,
            );
        }
    }
}

/// An open file description.
pub struct Handle {
    pub fs: Fs,
    pub ino: u64,
    /// Attributes at open.
    pub attr: Attr,
    pub flags: AtomicI32,
    pub cursor: tokio::sync::Mutex<u64>,
    pub lease: u64,
    pub entries: Mutex<Option<Arc<Vec<Entry>>>>,
    /// Whether the inode was already open here.
    shared: bool,
    stream: Stream,
    /// Owners that took record locks through this handle of a mount, and did
    /// not close it. The kernel announces the close of a process, but not that
    /// an open file description that owns locks itself is gone.
    pub(crate) lockers: Mutex<HashSet<u64>>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.fs.volume.release(self.ino);
    }
}

impl Handle {
    fn new(fs: &Fs, ino: u64, flags: i32) -> Self {
        // Register before checking that the inode still has a name.
        let shared = fs.volume.retain(ino);
        Self {
            shared,
            fs: fs.clone(),
            ino,
            attr: Attr {
                ino,
                kind: Kind::File,
                mode: 0,
                uid: 0,
                gid: 0,
                nlink: 0,
                size: 0,
                atime: 0,
                mtime: 0,
                ctime: 0,
                version: 0,
                rdev: 0,
            },
            flags: AtomicI32::new(flags),
            cursor: tokio::sync::Mutex::new(0),
            lease: fs.volume.lease(),
            entries: Mutex::new(None),
            stream: Stream::default(),
            lockers: Mutex::default(),
        }
    }

    fn check(&self, cred: &Cred, flags: i32) -> Res<()> {
        let mask = match flags & libc::O_ACCMODE {
            libc::O_RDONLY => READ,
            libc::O_WRONLY => WRITE,
            _ => READ | WRITE,
        };
        match self.attr.kind {
            Kind::Dir if mask & WRITE != 0 || flags & libc::O_CREAT != 0 => {
                return fail(libc::EISDIR)
            }
            Kind::File if flags & libc::O_DIRECTORY != 0 => return fail(libc::ENOTDIR),
            Kind::Symlink => return fail(libc::ELOOP),
            _ => {}
        }
        if flags & s3afs::sys::O_PATH != 0 {
            return Ok(());
        }
        // Only a kernel can open these, and a mount leaves them to it.
        if self.attr.kind.special() {
            return fail(libc::ENXIO);
        }
        cred.check(&self.attr, mask)
    }

    pub fn valid(&self) -> Res<()> {
        if !self.fs.volume.holds(self.lease) {
            return fail(libc::ESTALE);
        }
        Ok(())
    }

    fn access(&self) -> i32 {
        self.flags.load(Ordering::Relaxed)
    }

    pub fn readable(&self) -> bool {
        self.access() & libc::O_ACCMODE != libc::O_WRONLY && self.access() & s3afs::sys::O_PATH == 0
    }

    pub fn writable(&self) -> bool {
        self.access() & libc::O_ACCMODE != libc::O_RDONLY && self.access() & s3afs::sys::O_PATH == 0
    }

    pub async fn read(&self, offset: u64, len: usize) -> Res<Bytes> {
        if !self.readable() {
            return fail(libc::EBADF);
        }
        if self.attr.kind == Kind::Dir {
            return fail(libc::EISDIR);
        }
        let stream = Some(&self.stream);
        let bytes = self.fs.read(self.ino, offset, len, stream).await?;
        // The read refreshed the replica, so this sees a fence it passed.
        self.valid()?;
        Ok(bytes)
    }

    /// Write at an offset, or at end of file without one.
    pub async fn write(
        &self,
        offset: Option<u64>,
        data: Bytes,
        key: Option<String>,
        clear_ids: bool,
    ) -> Res<(u64, u64)> {
        if !self.writable() {
            return fail(libc::EBADF);
        }
        self.valid()?;
        let volume = &self.fs.volume;
        let durable = self.access() & (libc::O_SYNC | libc::O_DSYNC) != 0;
        let options = WriteOptions {
            at: offset,
            behind: volume.options.writeback && !durable,
            lease: self.lease,
            clear_ids,
            key,
        };
        self.fs.write(self.ino, data, options).await
    }

    /// Make a byte range read as zeros if `clear` is set, and part of the file
    /// if `grow` is. `clear_ids` names the caller's group if set-ID bits must go.
    pub async fn allocate(
        &self,
        (start, end): (u64, u64),
        clear: bool,
        grow: bool,
        clear_ids: Option<u32>,
    ) -> Res<()> {
        if !self.writable() {
            return fail(libc::EBADF);
        }
        self.valid()?;
        let ino = self.fs.stored(self.ino).ok_or(Errno(libc::EOPNOTSUPP))?;
        let volume = &self.fs.volume;
        volume.flush(ino).await?;
        let op = Op::Allocate {
            ino,
            start,
            end,
            clear,
            grow,
            clear_ids,
        };
        volume.submit_as(op, self.lease).await.map(|_| ())
    }

    pub async fn sync(&self) -> Res<()> {
        self.fs.flush(self.ino).await?;
        self.valid()
    }

    /// Take a new directory snapshot, or reuse the current one.
    pub async fn listing(&self, rewind: bool) -> Res<Arc<Vec<Entry>>> {
        if self.attr.kind != Kind::Dir {
            return fail(libc::ENOTDIR);
        }
        if !rewind {
            if let Some(entries) = self.entries.lock().clone() {
                return Ok(entries);
            }
        }
        let entries = Arc::new(self.fs.list(self.ino).await?);
        *self.entries.lock() = Some(entries.clone());
        Ok(entries)
    }
}
