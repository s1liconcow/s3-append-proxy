//! FUSE frontend. Linux checks permissions against fresh attributes. macOS
//! leaves that to the filesystem.

use crate::{
    lend::Recall,
    model::BLOCK,
    ops::{self, Cred, New, Res},
    readers::Readers,
    vfs::{Fs, Handle},
};
use bytes::Bytes;
use fuser::{
    AccessFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, LockType, Mode, MountOption, OpenFlags, Owner,
    RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty,
    ReplyEntry, ReplyLock, ReplyOpen, ReplyStatfs, ReplyWrite, Request, RequestId, SecurityContext,
    Session, SessionACL, SetAttr, TimeOrNow, WriteFlags,
};
use parking_lot::Mutex;
use s3afs::protocol::{self, Attr, Kind, Lock, LockClass, LockKind, SetTime};
use std::{
    collections::HashMap,
    ffi::OsStr,
    fs::File,
    future::Future,
    io::{self, Write},
    os::{
        fd::{AsFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    task::{Context, Waker},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime,
    sync::{mpsc, oneshot},
};

const MAX_WRITE: u32 = 1024 * 1024;
const MACOS: bool = cfg!(target_os = "macos");
/// Copying this much takes long enough to let another thread serve meanwhile.
const LARGE: usize = 256 * 1024;

pub struct Mount {
    fs: Fs,
    runtime: runtime::Handle,
    readers: Arc<Readers>,
    handles: Arc<Mutex<HashMap<u64, Arc<Handle>>>>,
    next: Arc<AtomicU64>,
    /// Lock requests that a signal can cancel.
    waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<()>>>>,
    /// How long the kernel may reuse attributes, names and pages. Zero sends
    /// every operation here.
    ttl: Duration,
    /// Closes when the kernel ends the session.
    _ended: mpsc::Sender<()>,
}

fn error(error: ops::Errno) -> Errno {
    Errno::from_i32(error.0)
}

fn time(nanos: i64) -> SystemTime {
    let offset = Duration::from_nanos(nanos.unsigned_abs());
    if nanos < 0 {
        UNIX_EPOCH - offset
    } else {
        UNIX_EPOCH + offset
    }
}

fn set_time(time: TimeOrNow) -> SetTime {
    match time {
        TimeOrNow::Now => SetTime::Now,
        TimeOrNow::SpecificTime(time) => SetTime::At(match time.duration_since(UNIX_EPOCH) {
            Ok(after) => after.as_nanos() as i64,
            Err(before) => -(before.duration().as_nanos() as i64),
        }),
    }
}

fn kind(kind: Kind) -> FileType {
    match kind {
        Kind::File => FileType::RegularFile,
        Kind::Dir => FileType::Directory,
        Kind::Symlink => FileType::Symlink,
    }
}

fn file_attr(attr: &Attr) -> FileAttr {
    FileAttr {
        ino: INodeNo(attr.ino),
        size: attr.size,
        blocks: attr.size.div_ceil(512),
        atime: time(attr.atime),
        mtime: time(attr.mtime),
        ctime: time(attr.ctime),
        crtime: time(attr.ctime),
        kind: kind(attr.kind),
        perm: attr.mode as u16,
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: 0,
        blksize: BLOCK,
        flags: 0,
    }
}

fn lock(
    kind: LockType,
    class: LockClass,
    owner: LockOwner,
    start: u64,
    end: u64,
    pid: u32,
) -> Lock {
    Lock {
        class,
        kind: match kind {
            LockType::Read => LockKind::Shared,
            LockType::Write => LockKind::Exclusive,
            LockType::Unlock => LockKind::Unlock,
        },
        owner: owner.0,
        start,
        // The kernel sends an inclusive end, and this one for end of file.
        end: if end >= i64::MAX as u64 {
            u64::MAX
        } else {
            end + 1
        },
        pid,
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        self.fs.volume.connect_kernel(None);
    }
}

/// Whether recalling attributes also stops a reply that is on its way. That
/// came between Linux 5.4 and 5.10.
fn recalls_replies() -> bool {
    if MACOS {
        return false;
    }
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    let mut parts = release.split(|c: char| !c.is_ascii_digit());
    let mut part = || parts.next()?.parse::<u32>().ok();
    (part(), part()) >= (Some(5), Some(10))
}

/// Make the kernel forget the attributes of an inode, but keep its pages.
/// `fuser::Notifier` would not tell that the kernel does not know the inode.
fn recall(device: OwnedFd) -> Recall {
    const INVAL_INODE: u32 = 2;
    let device = File::from(device);
    Box::new(move |ino| {
        let mut message = [0; 40];
        message[..4].copy_from_slice(&40u32.to_ne_bytes());
        message[4..8].copy_from_slice(&INVAL_INODE.to_ne_bytes());
        message[16..24].copy_from_slice(&ino.to_ne_bytes());
        // A negative offset leaves the page cache alone.
        message[24..32].copy_from_slice(&(-1i64).to_ne_bytes());
        (&device).write_all(&message)
    })
}

impl Mount {
    /// Mount in the background. Dropping the session unmounts. The channel
    /// closes if someone else unmounts.
    pub fn spawn(
        fs: Fs,
        path: &Path,
        allow_other: bool,
        ended: mpsc::Sender<()>,
    ) -> io::Result<fuser::BackgroundSession> {
        let ttl = fs.volume.options.max_staleness;
        let mut config = Config::default();
        config.mount_options = Self::options(&fs.volume.name, ttl);
        if allow_other {
            config.acl = SessionACL::All;
        }
        let threads = std::thread::available_parallelism()?.get().clamp(2, 8);
        config.n_threads = Some(threads);
        let readers = Arc::new(Readers::new(threads));
        config.clone_fd = !MACOS;
        let mount = Self {
            ttl,
            fs,
            runtime: runtime::Handle::current(),
            readers: readers.clone(),
            handles: Arc::default(),
            next: Arc::new(AtomicU64::new(1)),
            waiting: Arc::default(),
            _ended: ended,
        };
        let volume = mount.fs.volume.clone();
        let session = Session::new(mount, path, &config)?;
        // macOS has no descriptor for a mount.
        if !MACOS {
            readers.watch(session.as_fd().try_clone_to_owned()?);
        }
        if recalls_replies() {
            volume.connect_kernel(Some(recall(session.as_fd().try_clone_to_owned()?)));
        }
        session.spawn()
    }

    #[cfg(not(target_os = "macos"))]
    fn options(name: &str, _ttl: Duration) -> Vec<MountOption> {
        vec![
            MountOption::FSName(name.into()),
            MountOption::Subtype("s3afs".into()),
            MountOption::DefaultPermissions,
            MountOption::NoAtime,
            MountOption::NoDev,
            MountOption::NoSuid,
        ]
    }

    #[cfg(target_os = "macos")]
    fn options(name: &str, ttl: Duration) -> Vec<MountOption> {
        let mut options = vec![
            MountOption::FSName(name.into()),
            MountOption::NoAtime,
            MountOption::NoDev,
            MountOption::NoSuid,
        ];
        if cfg!(feature = "system-mount") {
            // The NFS client counts whole seconds.
            let seconds = ttl.as_secs();
            options.push(MountOption::CUSTOM(format!("actimeo={seconds}")));
            options.push(MountOption::AutoUnmount);
        } else {
            options.push(MountOption::CUSTOM(format!("volname={name}")));
        }
        options
    }

    #[cfg(not(target_os = "macos"))]
    fn cred(uid: u32, gid: u32) -> Cred {
        Cred {
            checked: true,
            ..Cred::new(uid, gid, [].into())
        }
    }

    #[cfg(target_os = "macos")]
    fn cred(uid: u32, gid: u32) -> Cred {
        Cred::new(uid, gid, crate::macos::groups(uid, gid))
    }

    fn caller(request: &Request) -> Cred {
        // Without an identity the kernel already denied creating anything.
        Self::cred(
            request.uid().unwrap_or(65534),
            request.gid().unwrap_or(65534),
        )
    }

    fn handle(&self, fh: FileHandle) -> Res<Arc<Handle>> {
        let handles = self.handles.lock();
        handles.get(&fh.0).cloned().ok_or(ops::Errno(libc::EBADF))
    }

    /// Finish a request on this thread if it never has to wait. Most lookups
    /// and cached reads do not, and handing them over would cost more than
    /// the work itself.
    fn run(&self, task: impl Future<Output = ()> + Send + 'static) {
        let _handling = self.readers.begin();
        let mut task = Box::pin(task);
        let _entered = self.runtime.enter();
        // Nothing needs to wake this poll. The new task polls again at once.
        let mut context = Context::from_waker(Waker::noop());
        if task.as_mut().poll(&mut context).is_pending() {
            self.runtime.spawn(task);
        }
    }

    /// The page cache splits a write where a new page begins, so that appends
    /// of two mounts could mix. Files opened for appending bypass it.
    fn open_flags(ttl: Duration, flags: i32) -> FopenFlags {
        if ttl.is_zero() || flags & libc::O_APPEND != 0 {
            FopenFlags::FOPEN_DIRECT_IO | FopenFlags::FOPEN_PARALLEL_DIRECT_WRITES
        } else {
            FopenFlags::FOPEN_KEEP_CACHE
        }
    }

    fn entry(&self, reply: ReplyEntry, result: impl Future<Output = Res<Attr>> + Send + 'static) {
        let ttl = self.ttl;
        self.run(async move {
            match result.await {
                Ok(attr) => reply.entry(&ttl, &file_attr(&attr), Generation(0)),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn done(&self, reply: ReplyEmpty, result: impl Future<Output = Res<()>> + Send + 'static) {
        self.run(async move {
            match result.await {
                Ok(()) => reply.ok(),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_lock(
        &self,
        request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        lock: Lock,
        wait: bool,
        reply: ReplyEmpty,
    ) {
        let handle = match self.handle(fh) {
            Ok(handle) => handle,
            Err(code) => return reply.error(error(code)),
        };
        let (fs, waiting, id) = (
            self.fs.clone(),
            self.waiting.clone(),
            request.request_id().0,
        );
        let (cancel, cancelled) = oneshot::channel();
        waiting.lock().insert(id, cancel);
        self.done(reply, async move {
            let result = tokio::select! {
                result = fs.lock(ino.0, lock, wait, handle.lease) => result,
                Ok(()) = cancelled => ops::fail(libc::EINTR),
            };
            waiting.lock().remove(&id);
            result
        });
    }
}

impl Filesystem for Mount {
    fn init(&mut self, _request: &Request, config: &mut KernelConfig) -> io::Result<()> {
        #[cfg(not(target_os = "macos"))]
        let wanted = {
            let mut wanted = InitFlags::FUSE_POSIX_LOCKS
                | InitFlags::FUSE_FLOCK_LOCKS
                | InitFlags::FUSE_ATOMIC_O_TRUNC
                | InitFlags::FUSE_PARALLEL_DIROPS
                // Shared mappings, which linkers and databases write through.
                | InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP;
            if !self.ttl.is_zero() {
                wanted |= InitFlags::FUSE_AUTO_INVAL_DATA
                    | InitFlags::FUSE_DO_READDIRPLUS
                    | InitFlags::FUSE_READDIRPLUS_AUTO;
            }
            wanted
        };
        // The gateway orders changes itself, so they may come at the same time.
        #[cfg(target_os = "macos")]
        let wanted = InitFlags::FUSE_POSIX_LOCKS
            | InitFlags::FUSE_FLOCK_LOCKS
            | InitFlags::FUSE_ATOMIC_O_TRUNC
            | InitFlags::FUSE_NODE_RWLOCK;
        for flag in wanted.iter() {
            if config.add_capabilities(flag).is_err() {
                tracing::warn!("the kernel does not support {flag:?}");
            }
        }
        let _ = config.set_max_write(MAX_WRITE);
        let _ = config.set_max_readahead(MAX_WRITE);
        let _ = config.set_max_background(128);
        let _ = config.set_congestion_threshold(96);
        Ok(())
    }

    fn interrupt(&self, _request: &Request, id: RequestId) -> Result<(), Errno> {
        // Only lock requests can wait for long. The rest finish on their own.
        if let Some(cancel) = self.waiting.lock().remove(&id.0) {
            let _ = cancel.send(());
        }
        Ok(())
    }

    fn lookup(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let ttl = self.ttl;
        self.run(async move {
            match fs.lookup_lent(parent.0, &name).await {
                Ok((attr, lent)) => {
                    reply.entry_with_ttls(&ttl.max(lent), &ttl, &file_attr(&attr), Generation(0))
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn getattr(&self, _request: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let (fs, ttl) = (self.fs.clone(), self.ttl);
        self.run(async move {
            match fs.getattr_lent(ino.0).await {
                Ok((attr, lent)) => reply.attr(&ttl.max(lent), &file_attr(&attr)),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn setattr(
        &self,
        request: &Request,
        ino: INodeNo,
        changes: SetAttr,
        fh: Option<FileHandle>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let (fs, ttl, cred) = (self.fs.clone(), self.ttl, Self::caller(request));
        let opened = fh.and_then(|fh| self.handle(fh).ok());
        // Linux has checked whether the caller may change the size.
        let writable = !MACOS || opened.is_some_and(|handle| handle.writable());
        let set = protocol::SetAttr {
            mode: changes.mode.map(|mode| u32::from(mode.bits()) & 0o7777),
            uid: changes.uid,
            gid: changes.gid,
            size: changes.size,
            atime: changes.atime.map(set_time),
            mtime: changes.mtime.map(set_time),
        };
        self.run(async move {
            match fs.setattr(&cred, ino.0, set, writable, None).await {
                Ok(attr) => reply.attr(&ttl, &file_attr(&attr)),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn readlink(&self, _request: &Request, ino: INodeNo, reply: ReplyData) {
        let fs = self.fs.clone();
        self.run(async move {
            match fs.readlink(ino.0).await {
                Ok(target) => reply.data(&target),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn mknod(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        kind: FileType,
        mode: Mode,
        _umask: Mode,
        _rdev: u32,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        if kind != FileType::RegularFile {
            return reply.error(Errno::from_i32(libc::EOPNOTSUPP));
        }
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let cred = Self::cred(owner.uid, owner.gid);
        let mode = u32::from(mode.bits()) & 0o7777;
        self.entry(reply, async move {
            fs.create(&cred, parent.0, &name, New::File, mode).await
        });
    }

    fn mkdir(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let cred = Self::cred(owner.uid, owner.gid);
        let mode = u32::from(mode.bits()) & 0o7777;
        self.entry(reply, async move {
            fs.create(&cred, parent.0, &name, New::Dir, mode).await
        });
    }

    fn symlink(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &Path,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let new = New::Symlink(target.as_os_str().as_bytes().to_vec());
        let cred = Self::cred(owner.uid, owner.gid);
        self.entry(reply, async move {
            fs.create(&cred, parent.0, &name, new, 0o777).await
        });
    }

    fn unlink(&self, request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let cred = Self::caller(request);
        self.done(reply, async move {
            fs.unlink(&cred, parent.0, &name, false).await
        });
    }

    fn rmdir(&self, request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let (fs, name) = (self.fs.clone(), name.as_bytes().to_vec());
        let cred = Self::caller(request);
        self.done(reply, async move {
            fs.unlink(&cred, parent.0, &name, true).await
        });
    }

    fn rename(
        &self,
        request: &Request,
        parent: INodeNo,
        name: &OsStr,
        new_parent: INodeNo,
        new_name: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        #[cfg(not(target_os = "macos"))]
        let supported = RenameFlags::RENAME_NOREPLACE;
        #[cfg(target_os = "macos")]
        let supported = RenameFlags::RENAME_EXCL;
        if !(flags - supported).is_empty() {
            return reply.error(Errno::EINVAL);
        }
        let noreplace = !flags.is_empty();
        let (fs, cred) = (self.fs.clone(), Self::caller(request));
        let (name, new_name) = (name.as_bytes().to_vec(), new_name.as_bytes().to_vec());
        self.done(reply, async move {
            let (from, to) = ((parent.0, &name[..]), (new_parent.0, &new_name[..]));
            fs.rename(&cred, from, to, noreplace).await
        });
    }

    fn link(
        &self,
        request: &Request,
        ino: INodeNo,
        new_parent: INodeNo,
        new_name: &OsStr,
        reply: ReplyEntry,
    ) {
        let (fs, name) = (self.fs.clone(), new_name.as_bytes().to_vec());
        let cred = Self::caller(request);
        self.entry(reply, async move {
            fs.link(&cred, ino.0, new_parent.0, &name).await
        });
    }

    fn open(
        &self,
        request: &Request,
        ino: INodeNo,
        flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let (fs, cred, ttl) = (self.fs.clone(), Self::caller(request), self.ttl);
        let (handles, next) = (self.handles.clone(), self.next.clone());
        self.run(async move {
            match fs.open(&cred, ino.0, flags.0 & !libc::O_CREAT).await {
                Ok(handle) => {
                    let fh = next.fetch_add(1, Ordering::Relaxed);
                    handles.lock().insert(fh, handle);
                    reply.opened(FileHandle(fh), Self::open_flags(ttl, flags.0));
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn create(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        flags: OpenFlags,
        _kill_suid_gid: bool,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyCreate,
    ) {
        let (fs, ttl, name) = (self.fs.clone(), self.ttl, name.as_bytes().to_vec());
        let (handles, next) = (self.handles.clone(), self.next.clone());
        let cred = Self::cred(owner.uid, owner.gid);
        let mode = u32::from(mode.bits()) & 0o7777;
        self.run(async move {
            let flags = flags.0 | libc::O_CREAT;
            match fs.open_name(&cred, parent.0, &name, flags, mode).await {
                Ok(handle) => {
                    let fh = next.fetch_add(1, Ordering::Relaxed);
                    let attr = file_attr(&handle.attr);
                    handles.lock().insert(fh, handle);
                    let flags = Self::open_flags(ttl, flags);
                    reply.created(&ttl, &attr, Generation(0), FileHandle(fh), flags);
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn read(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let handle = match self.handle(fh) {
            Ok(handle) => handle,
            Err(code) => return reply.error(error(code)),
        };
        let readers = self.readers.clone();
        self.run(async move {
            if size as usize >= LARGE {
                readers.copy();
            }
            // The page cache also reads through write-only descriptors.
            let fs = &handle.fs;
            let result = if handle.readable() {
                handle.read(offset, size as usize).await
            } else {
                fs.volume
                    .read(handle.ino, offset, size as usize, None)
                    .await
            };
            match result {
                Ok(bytes) => reply.data(&bytes),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn write(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        write_flags: WriteFlags,
        flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let handle = match self.handle(fh) {
            Ok(handle) => handle,
            Err(code) => return reply.error(error(code)),
        };
        // The kernel's idea of end of file can be stale, so appends ignore it.
        // Pages written back from a mapping keep their own offset.
        let append =
            flags.0 & libc::O_APPEND != 0 && !write_flags.contains(WriteFlags::FUSE_WRITE_CACHE);
        let at = (!append).then_some(offset);
        let data = Bytes::copy_from_slice(data);
        let readers = self.readers.clone();
        self.run(async move {
            if data.len() >= LARGE {
                readers.copy();
            }
            match handle.write(at, data, None, false).await {
                Ok((_, count)) => reply.written(count as u32),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn flush(
        &self,
        _request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let handle = self.handle(fh);
        self.done(reply, async move {
            let handle = handle?;
            let fs = &handle.fs;
            fs.unlock(ino.0, LockClass::Posix, lock_owner.0, handle.lease)
                .await;
            fs.volume.flush(ino.0).await
        });
    }

    fn release(
        &self,
        _request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let handle = self.handles.lock().remove(&fh.0);
        self.done(reply, async move {
            if let (Some(handle), Some(owner)) = (handle, lock_owner) {
                let lease = handle.lease;
                handle
                    .fs
                    .unlock(ino.0, LockClass::Flock, owner.0, lease)
                    .await;
            }
            Ok(())
        });
    }

    fn fsync(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let handle = self.handle(fh);
        self.done(reply, async move { handle?.sync().await });
    }

    fn opendir(&self, request: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        let (fs, cred) = (self.fs.clone(), Self::caller(request));
        let (handles, next) = (self.handles.clone(), self.next.clone());
        self.run(async move {
            match fs.open(&cred, ino.0, flags.0).await {
                Ok(handle) => {
                    let fh = next.fetch_add(1, Ordering::Relaxed);
                    handles.lock().insert(fh, handle);
                    reply.opened(FileHandle(fh), FopenFlags::empty());
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn readdir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let (handle, readers) = (self.handle(fh), self.readers.clone());
        self.run(async move {
            if offset == 0 {
                readers.long();
            }
            let entries = async { handle?.listing(offset == 0).await };
            match entries.await {
                Ok(entries) => {
                    for (index, entry) in entries.iter().enumerate().skip(offset as usize) {
                        let name = OsStr::from_bytes(&entry.name);
                        let next = index as u64 + 1;
                        if reply.add(INodeNo(entry.ino), next, kind(entry.kind), name) {
                            break;
                        }
                    }
                    reply.ok();
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn readdirplus(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let (handle, ttl) = (self.handle(fh), self.ttl);
        let readers = self.readers.clone();
        self.run(async move {
            if offset == 0 {
                readers.long();
            }
            let entries = async {
                let handle = handle?;
                Ok((handle.listing(offset == 0).await?, handle.fs.clone()))
            };
            match entries.await {
                Ok((entries, fs)) => {
                    for (index, entry) in entries.iter().enumerate().skip(offset as usize) {
                        // Skip names removed since the snapshot was taken.
                        let Ok(attr) = fs.cached_attr(entry.ino) else {
                            continue;
                        };
                        let (name, attr) = (OsStr::from_bytes(&entry.name), file_attr(&attr));
                        if reply.add(index as u64 + 1, name, &ttl, &attr, Generation(0)) {
                            break;
                        }
                    }
                    reply.ok();
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn releasedir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.handles.lock().remove(&fh.0);
        reply.ok();
    }

    fn fsyncdir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        // Namespace changes are durable before they are acknowledged.
        reply.ok();
    }

    fn statfs(&self, _request: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let fs = self.fs.clone();
        self.run(async move {
            match fs.statfs().await {
                Ok(stat) => {
                    let free = stat.capacity.saturating_sub(stat.used) / 4096;
                    let inodes = stat.max_inodes.saturating_sub(stat.inodes);
                    reply.statfs(
                        stat.capacity / 4096,
                        free,
                        free,
                        stat.max_inodes,
                        inodes,
                        4096,
                        255,
                        4096,
                    );
                }
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn access(&self, request: &Request, ino: INodeNo, mask: AccessFlags, reply: ReplyEmpty) {
        if !MACOS {
            return reply.ok();
        }
        let (fs, cred) = (self.fs.clone(), Self::caller(request));
        let mask = mask.bits() as u32 & (ops::READ | ops::WRITE | ops::EXEC);
        self.done(
            reply,
            async move { cred.check(&fs.getattr(ino.0).await?, mask) },
        );
    }

    fn getlk(
        &self,
        _request: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        lock_owner: LockOwner,
        start: u64,
        end: u64,
        lock_type: LockType,
        reply: ReplyLock,
    ) {
        let fs = self.fs.clone();
        let wanted = lock(lock_type, LockClass::Posix, lock_owner, start, end, 0);
        self.run(async move {
            match fs.get_lock(ino.0, &wanted).await {
                Ok(Some(held)) => {
                    let kind = match held.kind {
                        LockKind::Shared => LockType::Read,
                        _ => LockType::Write,
                    };
                    let end = (held.end - 1).min(i64::MAX as u64);
                    reply.locked(held.start, end, kind, held.pid);
                }
                Ok(None) => reply.locked(start, end, LockType::Unlock, 0),
                Err(code) => reply.error(error(code)),
            }
        });
    }

    fn setlk(
        &self,
        request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        lock_owner: LockOwner,
        start: u64,
        end: u64,
        lock_type: LockType,
        pid: u32,
        sleep: bool,
        reply: ReplyEmpty,
    ) {
        let wanted = lock(lock_type, LockClass::Posix, lock_owner, start, end, pid);
        self.apply_lock(request, ino, fh, wanted, sleep, reply);
    }

    fn flock(
        &self,
        request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        lock_owner: LockOwner,
        lock_type: LockType,
        pid: u32,
        sleep: bool,
        reply: ReplyEmpty,
    ) {
        let whole = i64::MAX as u64;
        let wanted = lock(lock_type, LockClass::Flock, lock_owner, 0, whole, pid);
        self.apply_lock(request, ino, fh, wanted, sleep, reply);
    }
}
