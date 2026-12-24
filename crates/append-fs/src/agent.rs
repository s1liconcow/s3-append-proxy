//! Handle-based requests from the C API, the preload library and HTTP RPC.

use crate::{
    model::ROOT,
    ops::{fail, Cred, Errno, New, Res},
    vfs::{Fs, Handle, Place, Scope, Walk},
};
use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use s3afs::protocol::{
    head, lengths, At, Kind, Lock, LockClass, Request, Response, Target, VERSION,
};
use std::{
    collections::{HashMap, HashSet},
    io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use tokio::{
    io::{unix::AsyncFd, AsyncReadExt, AsyncWriteExt, Interest},
    net::{UnixListener, UnixStream},
};

/// Close handles opened over HTTP after this long without use.
const REMOTE_IDLE: Duration = Duration::from_secs(900);

struct Open {
    handle: Arc<Handle>,
    uid: u32,
    /// The process that must stay alive. Anchored handles outlive theirs.
    pid: Option<u32>,
    used: Instant,
    anchored: bool,
}

#[derive(Default)]
struct Process {
    /// Inodes on which the process holds record locks.
    locked: HashSet<u64>,
}

/// The identity and conventions of one caller.
#[derive(Clone)]
pub struct Peer {
    pub cred: Cred,
    /// Absent for remote callers.
    pub pid: Option<u32>,
    /// Report symlinks leaving the volume instead of following them within it.
    pub linux_paths: bool,
}

pub struct Agent {
    pub fs: Fs,
    open: Mutex<HashMap<u64, Open>>,
    processes: Mutex<HashMap<u32, Process>>,
}

/// A response, its file bytes, and a descriptor to pass along.
pub type Answer = (Response, Bytes, Option<OwnedFd>);

fn last_error() -> Errno {
    Errno(
        io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO),
    )
}

/// A pipe whose read end stands for an open description in client processes.
/// Its inode number identifies it, reading it directly fails, and the write end
/// reports when every copy has been closed.
fn anchor() -> Res<(u64, OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } < 0 {
        return Err(last_error());
    }
    // SAFETY: both descriptors were just created and have no other owner.
    let (reader, writer) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    if unsafe { libc::fstat(reader.as_raw_fd(), stat.as_mut_ptr()) } < 0 {
        return Err(last_error());
    }
    let id = unsafe { stat.assume_init() }.st_ino;
    Ok((id, reader, writer))
}

fn poll_fd(fd: OwnedFd, interest: Interest) -> io::Result<AsyncFd<OwnedFd>> {
    // SAFETY: an `OwnedFd` keeps the same open descriptor until it is dropped.
    unsafe { AsyncFd::register_with_interest(fd, interest) }.map_err(Into::into)
}

async fn wait_closed(writer: OwnedFd) {
    let Ok(writer) = poll_fd(writer, Interest::ERROR) else {
        return;
    };
    while let Ok(mut ready) = writer.ready(Interest::ERROR).await {
        if ready.ready().is_error() || ready.ready().is_write_closed() {
            return;
        }
        ready.clear_ready();
    }
}

fn pidfd(pid: u32) -> io::Result<AsyncFd<OwnedFd>> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call above returned a new descriptor.
    poll_fd(
        unsafe { OwnedFd::from_raw_fd(fd as i32) },
        Interest::READABLE,
    )
}

enum Reach {
    At(Place),
    Outside(Vec<u8>),
}

/// Unwrap a path inside the volume, or answer with where it leads.
macro_rules! place {
    ($walk:expr) => {
        match $walk {
            Reach::At(place) => place,
            Reach::Outside(path) => return Ok((Response::Redirect(path), Bytes::new(), None)),
        }
    };
}

impl Agent {
    pub fn new(fs: Fs) -> Arc<Self> {
        let agent = Arc::new(Self {
            fs,
            open: Mutex::default(),
            processes: Mutex::default(),
        });
        let weak = Arc::downgrade(&agent);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(REMOTE_IDLE / 15).await;
                let Some(agent) = weak.upgrade() else {
                    return;
                };
                let idle = |open: &Open| {
                    open.pid.is_none() && !open.anchored && open.used.elapsed() > REMOTE_IDLE
                };
                let stale: Vec<_> = {
                    let open = agent.open.lock();
                    open.iter()
                        .filter(|(_, o)| idle(o))
                        .map(|(id, _)| *id)
                        .collect()
                };
                for id in stale {
                    let _ = agent.close(id).await;
                }
            }
        });
        agent
    }

    fn handle(&self, peer: &Peer, id: u64) -> Res<Arc<Handle>> {
        let mut open = self.open.lock();
        match open.get_mut(&id) {
            Some(open) if peer.cred.uid == 0 || open.uid == peer.cred.uid => {
                open.used = Instant::now();
                Ok(open.handle.clone())
            }
            _ => fail(libc::EBADF),
        }
    }

    async fn close(&self, id: u64) -> Res<()> {
        let open = self.open.lock().remove(&id).ok_or(Errno(libc::EBADF))?;
        let handle = open.handle;
        self.fs
            .unlock(handle.ino, LockClass::Flock, id, handle.lease)
            .await;
        self.fs.volume.flush(handle.ino).await
    }

    /// Release what a local process holds once it exits.
    fn watch(self: &Arc<Self>, pid: u32) {
        let mut processes = self.processes.lock();
        if processes.contains_key(&pid) {
            return;
        }
        processes.insert(pid, Process::default());
        drop(processes);
        let agent = self.clone();
        tokio::spawn(async move {
            if let Ok(exit) = pidfd(pid) {
                let _ = exit.readable().await;
            }
            let process = agent.processes.lock().remove(&pid).unwrap_or_default();
            for ino in process.locked {
                let lease = agent.fs.volume.lease();
                agent
                    .fs
                    .unlock(ino, LockClass::Posix, pid.into(), lease)
                    .await;
            }
            let ids: Vec<_> = agent
                .open
                .lock()
                .iter()
                .filter(|(_, open)| open.pid == Some(pid))
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                let _ = agent.close(id).await;
            }
        });
    }

    fn register(
        self: &Arc<Self>,
        peer: &Peer,
        handle: Arc<Handle>,
        anchored: bool,
    ) -> Res<(u64, Option<OwnedFd>)> {
        let mut entry = Open {
            handle,
            uid: peer.cred.uid,
            pid: None,
            used: Instant::now(),
            anchored,
        };
        if anchored {
            let (id, reader, writer) = anchor()?;
            self.open.lock().insert(id, entry);
            let agent = self.clone();
            tokio::spawn(async move {
                wait_closed(writer).await;
                let _ = agent.close(id).await;
            });
            return Ok((id, Some(reader)));
        }
        entry.pid = peer.pid;
        let mut id = [0; 8];
        getrandom::fill(&mut id).map_err(|_| Errno(libc::EIO))?;
        // Inode numbers of pipes never have the top bit set.
        let id = u64::from_le_bytes(id) | 1 << 63;
        self.open.lock().insert(id, entry);
        if let Some(pid) = peer.pid {
            self.watch(pid);
        }
        Ok((id, None))
    }

    async fn walk(&self, peer: &Peer, at: &At, follow: bool) -> Res<Reach> {
        self.resolve(peer, at, follow, 0).await
    }

    /// `rules` are the `RESOLVE_` flags of `openat2`.
    async fn resolve(&self, peer: &Peer, at: &At, follow: bool, rules: u64) -> Res<Reach> {
        // A volume has no magic links or mount points to refuse.
        let harmless = libc::RESOLVE_NO_MAGICLINKS | libc::RESOLVE_NO_XDEV;
        let known = libc::RESOLVE_BENEATH | libc::RESOLVE_NO_SYMLINKS | harmless;
        if rules & !known != 0 {
            return fail(libc::EINVAL);
        }
        let scope = Scope {
            linux: peer.linux_paths,
            beneath: rules & libc::RESOLVE_BENEATH != 0,
            no_symlinks: rules & libc::RESOLVE_NO_SYMLINKS != 0,
        };
        let base = match at.dir {
            Some(id) => {
                let dir = self.handle(peer, id)?;
                if dir.attr.kind != Kind::Dir {
                    return fail(libc::ENOTDIR);
                }
                dir.ino
            }
            None => ROOT,
        };
        let walk = self
            .fs
            .walk(&peer.cred, base, &at.path, follow, scope)
            .await?;
        Ok(match walk {
            Walk::Found(place) => Reach::At(place),
            Walk::Outside(_) if rules & libc::RESOLVE_NO_XDEV != 0 => return fail(libc::EXDEV),
            Walk::Outside(path) => Reach::Outside(path),
        })
    }

    async fn open(
        &self,
        peer: &Peer,
        at: &At,
        flags: i32,
        mode: u32,
        rules: u64,
    ) -> Res<Result<Arc<Handle>, Vec<u8>>> {
        let create = flags & libc::O_CREAT != 0;
        let exclusive = create && flags & libc::O_EXCL != 0;
        if create && flags & libc::O_DIRECTORY != 0 {
            return fail(libc::EINVAL);
        }
        let follow = !exclusive && flags & libc::O_NOFOLLOW == 0;
        for _ in 0..16 {
            let place = match self.resolve(peer, at, follow, rules).await? {
                Reach::At(place) => place,
                Reach::Outside(path) => return Ok(Err(path)),
            };
            if create && place.dir {
                return fail(libc::EISDIR);
            }
            let result = match (&place.node, &place.name) {
                (Some(_), _) if exclusive => return fail(libc::EEXIST),
                (None, Some(name)) if create => {
                    // Decide again if someone else creates the name first.
                    let flags = flags | libc::O_EXCL;
                    self.fs
                        .open_name(&peer.cred, place.parent, name, flags, mode)
                        .await
                }
                _ => self.fs.open(&peer.cred, place.ino()?, flags).await,
            };
            match result {
                Err(Errno(libc::EEXIST)) if !exclusive => {}
                Err(Errno(libc::ENOENT | libc::ESTALE)) if create => {}
                result => return result.map(Ok),
            }
        }
        fail(libc::EBUSY)
    }

    /// Answer one request. `data` holds the bytes to write.
    pub async fn answer(self: &Arc<Self>, peer: &Peer, request: Request, data: Bytes) -> Answer {
        match self.dispatch(peer, request, data).await {
            Ok(answer) => answer,
            Err(Errno(code)) => (Response::Error(code), Bytes::new(), None),
        }
    }

    async fn dispatch(self: &Arc<Self>, peer: &Peer, request: Request, data: Bytes) -> Res<Answer> {
        let fs = &self.fs;
        let cred = &peer.cred;
        let response = match request {
            Request::Hello { .. } => Response::Hello {
                version: VERSION,
                volume: fs.volume.name.clone(),
                uuid: hex::encode(&fs.volume.format.uuid),
            },
            Request::Open {
                at,
                flags,
                mode,
                anchor,
                resolve,
            } => {
                let handle = match self.open(peer, &at, flags, mode, resolve).await? {
                    Ok(handle) => handle,
                    Err(path) => return Ok((Response::Redirect(path), Bytes::new(), None)),
                };
                let (attr, flags) = (handle.attr, handle.flags.load(Ordering::Relaxed));
                let (id, fd) = self.register(peer, handle, anchor && peer.pid.is_some())?;
                let opened = Response::Opened {
                    handle: id,
                    flags,
                    attr,
                };
                return Ok((opened, Bytes::new(), fd));
            }
            Request::Attach { handle: id } => {
                let handle = self.handle(peer, id)?;
                Response::Opened {
                    handle: id,
                    flags: handle.flags.load(Ordering::Relaxed),
                    attr: handle.attr,
                }
            }
            Request::Close { handle } => {
                self.handle(peer, handle)?;
                self.close(handle).await?;
                Response::Done
            }
            Request::Read {
                handle,
                offset,
                len,
            } => {
                let handle = self.handle(peer, handle)?;
                let len = (len as usize).min(s3afs::protocol::MAX_IO);
                let bytes = match offset {
                    Some(offset) => handle.read(offset, len).await?,
                    None => {
                        let mut cursor = handle.cursor.lock().await;
                        let bytes = handle.read(*cursor, len).await?;
                        *cursor += bytes.len() as u64;
                        bytes
                    }
                };
                return Ok((Response::Data, bytes, None));
            }
            Request::Write {
                handle,
                offset,
                append,
                key,
            } => {
                let handle = self.handle(peer, handle)?;
                let append = append || handle.flags.load(Ordering::Relaxed) & libc::O_APPEND != 0;
                let clear_ids = cred.uid != 0;
                let (start, count) = match offset {
                    // Linux appends here too, whatever offset pwrite names.
                    Some(offset) => {
                        let at = (!append).then_some(offset);
                        handle.write(at, data, key, clear_ids).await?
                    }
                    None => {
                        let mut cursor = handle.cursor.lock().await;
                        let at = (!append).then_some(*cursor);
                        let (start, count) = handle.write(at, data, key, clear_ids).await?;
                        *cursor = start + count;
                        (start, count)
                    }
                };
                Response::Written { start, count }
            }
            Request::Seek {
                handle,
                offset,
                whence,
            } => {
                let handle = self.handle(peer, handle)?;
                let mut cursor = handle.cursor.lock().await;
                let base = match whence {
                    libc::SEEK_SET => 0,
                    libc::SEEK_CUR => *cursor,
                    libc::SEEK_END => fs.getattr(handle.ino).await?.size,
                    libc::SEEK_DATA | libc::SEEK_HOLE => {
                        // Report the whole file as data, as POSIX allows.
                        let size = fs.getattr(handle.ino).await?.size;
                        if offset < 0 || offset as u64 >= size {
                            return fail(libc::ENXIO);
                        }
                        *cursor = if whence == libc::SEEK_DATA {
                            offset as u64
                        } else {
                            size
                        };
                        return Ok((Response::Offset(*cursor), Bytes::new(), None));
                    }
                    _ => return fail(libc::EINVAL),
                };
                let target = base
                    .checked_add_signed(offset)
                    .filter(|target| *target <= i64::MAX as u64)
                    .ok_or(Errno(libc::EINVAL))?;
                *cursor = target;
                Response::Offset(target)
            }
            Request::Flags { handle, set } => {
                let handle = self.handle(peer, handle)?;
                if let Some(set) = set {
                    let settable = libc::O_APPEND | libc::O_NONBLOCK | libc::O_NOATIME;
                    handle
                        .flags
                        .update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                            old & !settable | set & settable
                        });
                }
                Response::Flags(handle.flags.load(Ordering::Relaxed))
            }
            Request::Stat { target } => {
                let ino = match target {
                    Target::Handle(handle) => self.handle(peer, handle)?.ino,
                    Target::Path(at, follow) => {
                        place!(self.walk(peer, &at, follow).await?).ino()?
                    }
                };
                Response::Attr(fs.getattr(ino).await?)
            }
            Request::SetAttr { target, set } => {
                let (ino, writable) = match target {
                    Target::Handle(handle) => {
                        let handle = self.handle(peer, handle)?;
                        if set.size.is_some() && !handle.writable() {
                            return fail(libc::EINVAL);
                        }
                        handle.valid()?;
                        (handle.ino, handle.writable())
                    }
                    Target::Path(at, follow) => {
                        (place!(self.walk(peer, &at, follow).await?).ino()?, false)
                    }
                };
                Response::Attr(fs.setattr(cred, ino, set, writable, None).await?)
            }
            Request::Access { at, mask, follow } => {
                let ino = place!(self.walk(peer, &at, follow).await?).ino()?;
                cred.check(&fs.getattr(ino).await?, mask)?;
                Response::Done
            }
            Request::Mkdir { at, mode } => {
                let (parent, name) =
                    place!(self.walk(peer, &at, false).await?).entry(libc::EEXIST)?;
                fs.create(cred, parent, &name, New::Dir, mode).await?;
                Response::Done
            }
            Request::Unlink { at, dir } => {
                let place = place!(self.walk(peer, &at, false).await?);
                if place.dir && !dir {
                    place.ino()?;
                    return fail(libc::EISDIR);
                }
                let missing = match at.path.ends_with(b"..") {
                    true if dir => libc::ENOTEMPTY,
                    false if at.path.ends_with(b".") => libc::EINVAL,
                    _ if dir => libc::EBUSY,
                    _ => libc::EISDIR,
                };
                let (parent, name) = place.entry(missing)?;
                fs.unlink(cred, parent, &name, dir).await?;
                Response::Done
            }
            Request::Rename {
                from,
                to,
                noreplace,
            } => {
                let source = place!(self.walk(peer, &from, false).await?);
                let target = place!(self.walk(peer, &to, false).await?);
                if source.dir || target.dir {
                    source.ino()?;
                    if source.node.is_some_and(|(_, kind)| kind != Kind::Dir) {
                        return fail(libc::ENOTDIR);
                    }
                }
                let from = source.entry(libc::EBUSY)?;
                let to = target.entry(libc::EBUSY)?;
                fs.rename(cred, (from.0, &from.1), (to.0, &to.1), noreplace)
                    .await?;
                Response::Done
            }
            Request::Link { from, to, follow } => {
                let ino = place!(self.walk(peer, &from, follow).await?).ino()?;
                let target = place!(self.walk(peer, &to, false).await?);
                if target.dir {
                    return fail(libc::ENOENT);
                }
                let (parent, name) = target.entry(libc::EEXIST)?;
                fs.link(cred, ino, parent, &name).await?;
                Response::Done
            }
            Request::Symlink { target, at } => {
                let place = place!(self.walk(peer, &at, false).await?);
                if place.dir {
                    return fail(libc::ENOENT);
                }
                let (parent, name) = place.entry(libc::EEXIST)?;
                fs.create(cred, parent, &name, New::Symlink(target), 0o777)
                    .await?;
                Response::Done
            }
            Request::ReadLink { at } => {
                let ino = place!(self.walk(peer, &at, false).await?).ino()?;
                Response::Path(fs.readlink(ino).await?)
            }
            Request::ReadDir { handle, position } => {
                let handle = self.handle(peer, handle)?;
                let entries = handle.listing(position == 0).await?;
                let start = (position as usize).min(entries.len());
                let end = entries.len().min(start + 1024);
                Response::Entries(entries[start..end].to_vec())
            }
            Request::Sync { handle } => {
                self.handle(peer, handle)?.sync().await?;
                Response::Done
            }
            Request::StatFs => Response::StatFs(fs.statfs().await?),
            Request::Lock { handle, lock, wait } => {
                self.lock(peer, handle, lock, wait).await?;
                Response::Done
            }
            Request::GetLock { handle: id, lock } => {
                let handle = self.handle(peer, id)?;
                let lock = Self::owned(peer, id, lock)?;
                Response::Lock(fs.get_lock(handle.ino, &lock).await?)
            }
            Request::DirPath { handle } => {
                let handle = self.handle(peer, handle)?;
                Response::Path(fs.dir_path(handle.ino).await?)
            }
        };
        Ok((response, Bytes::new(), None))
    }

    /// Record locks belong to the process, and `flock` locks to the open file.
    fn owned(peer: &Peer, handle: u64, lock: Lock) -> Res<Lock> {
        let owner = match (lock.class, peer.pid) {
            (LockClass::Flock, _) => handle,
            (LockClass::Posix, Some(pid)) => pid.into(),
            (LockClass::Posix, None) => return fail(libc::EOPNOTSUPP),
        };
        Ok(Lock { owner, ..lock })
    }

    async fn lock(self: &Arc<Self>, peer: &Peer, id: u64, lock: Lock, wait: bool) -> Res<()> {
        let handle = self.handle(peer, id)?;
        let lock = Self::owned(peer, id, lock)?;
        if let (LockClass::Posix, Some(pid)) = (lock.class, peer.pid) {
            self.watch(pid);
            if let Some(process) = self.processes.lock().get_mut(&pid) {
                process.locked.insert(handle.ino);
            }
        }
        self.fs.lock(handle.ino, lock, wait, handle.lease).await
    }

    /// Serve local processes, identified by their kernel credentials.
    pub async fn serve(self: Arc<Self>, listener: UnixListener) -> io::Result<()> {
        loop {
            let (stream, _) = listener.accept().await?;
            let agent = self.clone();
            tokio::spawn(async move {
                if let Err(error) = agent.converse(stream).await {
                    tracing::debug!("agent connection ended: {error:#}");
                }
            });
        }
    }

    async fn converse(self: Arc<Self>, mut stream: UnixStream) -> Result<()> {
        let identity = stream.peer_cred()?;
        let mut peer = Peer {
            cred: Cred::new(identity.uid(), identity.gid(), peer_groups(&stream).into()),
            pid: identity.pid().map(|pid| pid as u32),
            linux_paths: false,
        };
        let mut message = Vec::new();
        loop {
            let mut prefix = [0; 8];
            if stream.read_exact(&mut prefix).await.is_err() {
                return Ok(());
            }
            let (size, length) = lengths(prefix).context("oversized request")?;
            message.resize(size, 0);
            stream.read_exact(&mut message).await?;
            let mut data = BytesMut::with_capacity(length);
            while data.len() < length {
                let mut rest = (&mut stream).take((length - data.len()) as u64);
                anyhow::ensure!(rest.read_buf(&mut data).await? > 0, "incomplete request");
            }
            let request = minicbor::decode(&message)?;
            if let Request::Hello { linux_paths, .. } = request {
                peer.linux_paths = linux_paths;
            }
            let blocking = matches!(request, Request::Lock { wait: true, .. });
            let answer = self.answer(&peer, request, data.freeze());
            let (response, bytes, fd) = if blocking {
                // Give up waiting for a lock once the process has died.
                tokio::select! {
                    answer = answer => answer,
                    () = hangup(&stream) => return Ok(()),
                }
            } else {
                answer.await
            };
            let mut frame = head(&response, bytes.len());
            if let Some(fd) = fd {
                let sent = stream
                    .async_io(Interest::WRITABLE, || send_with(&stream, &frame, &fd))
                    .await?;
                frame.drain(..sent);
            }
            if bytes.len() <= 16 * 1024 {
                frame.extend_from_slice(&bytes);
                stream.write_all(&frame).await?;
            } else {
                stream.write_all(&frame).await?;
                stream.write_all(&bytes).await?;
            }
        }
    }
}

/// Wait until the peer closes, or breaks the protocol by sending more.
async fn hangup(stream: &UnixStream) {
    let peek = || {
        let mut byte = 0u8;
        let flags = libc::MSG_PEEK | libc::MSG_DONTWAIT;
        let into = std::ptr::from_mut(&mut byte).cast();
        match unsafe { libc::recv(stream.as_raw_fd(), into, 1, flags) } {
            count if count < 0 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    };
    let _ = stream.async_io(Interest::READABLE, peek).await;
}

fn peer_groups(stream: &UnixStream) -> Vec<u32> {
    let mut groups = vec![0u32; 256];
    loop {
        let mut size = (groups.len() * 4) as libc::socklen_t;
        let result = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERGROUPS,
                groups.as_mut_ptr().cast(),
                &mut size,
            )
        };
        if result == 0 {
            groups.truncate(size as usize / 4);
            return groups;
        }
        if io::Error::last_os_error().raw_os_error() != Some(libc::ERANGE) {
            return Vec::new();
        }
        groups.resize(size as usize / 4, 0);
    }
}

fn send_with(stream: &UnixStream, bytes: &[u8], fd: &OwnedFd) -> io::Result<usize> {
    let mut control = [0u64; 4];
    let mut part = libc::iovec {
        iov_base: bytes.as_ptr() as *mut _,
        iov_len: bytes.len(),
    };
    // SAFETY: the control buffer is aligned and large enough for one
    // descriptor, and every pointer outlives the call.
    let sent = unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = libc::CMSG_SPACE(4) as _;
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(4) as _;
        std::ptr::write_unaligned(libc::CMSG_DATA(header).cast(), fd.as_raw_fd());
        libc::sendmsg(stream.as_raw_fd(), &message, libc::MSG_NOSIGNAL)
    };
    if sent < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(sent as usize)
}

/// Bind a socket that only its owner can use unless `mode` says otherwise. The
/// path is replaced only if nothing is listening on it.
pub fn listen(path: &Path, mode: u32) -> Result<UnixListener> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    if let Ok(found) = std::fs::symlink_metadata(path) {
        anyhow::ensure!(
            found.file_type().is_socket(),
            "{} exists and is not a socket",
            path.display()
        );
        anyhow::ensure!(
            std::os::unix::net::UnixStream::connect(path).is_err(),
            "another gateway is listening on {}",
            path.display()
        );
        std::fs::remove_file(path)?;
    }
    let listener =
        UnixListener::bind(path).with_context(|| format!("listen on {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    Ok(listener)
}
