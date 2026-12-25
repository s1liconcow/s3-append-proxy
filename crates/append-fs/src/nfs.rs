//! NFS version 3 over TCP, with the MOUNT protocol on the same port.
//!
//! File handles name the volume and inode, so any gateway accepts a handle
//! issued by another, also after a restart. Unstable writes are buffered until
//! COMMIT. Locking needs the separate NLM protocol, so clients mount with
//! `nolock`.

use crate::{
    data::{Stream, WriteOptions},
    model::ROOT,
    ops::{Cred, Errno, New, Res, EXEC, READ, WRITE},
    vfs::Fs,
};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use hashlink::LruCache;
use parking_lot::Mutex;
use s3afs::protocol::{device, device_parts, Attr, Entry, Kind, SetAttr, SetTime};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Semaphore},
};

const NFS: u32 = 100_003;
const MOUNT: u32 = 100_005;
const MAX_TRANSFER: u32 = 1024 * 1024;
const MAX_RECORD: usize = MAX_TRANSFER as usize + 64 * 1024;
const CONCURRENCY: usize = 64;

const NOT_SYNC: u32 = 10002;
const BAD_COOKIE: u32 = 10003;
const BAD_TYPE: u32 = 10007;
const TOO_SMALL: u32 = 10005;
const BAD_HANDLE: u32 = 10001;

type Listing = Arc<Vec<(u64, Entry)>>;

pub struct Server {
    fs: Fs,
    root_squash: bool,
    /// Changes on restart, which tells clients to resend unstable writes.
    verifier: [u8; 8],
    streams: Mutex<LruCache<u64, Arc<Stream>>>,
    listings: Mutex<LruCache<(u64, u64), Listing>>,
    /// Replies to recent changes, for clients that reconnect and resend.
    replies: Mutex<LruCache<(std::net::IpAddr, u32, u32, u32), Bytes>>,
}

/// A malformed argument, answered with GARBAGE_ARGS.
struct Garbage;
type Args<T> = Result<T, Garbage>;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Args<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(count).ok_or(Garbage)?;
        self.0 = rest;
        Ok(head)
    }

    fn u32(&mut self) -> Args<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Args<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn bool(&mut self) -> Args<bool> {
        Ok(self.u32()? != 0)
    }

    fn opaque(&mut self) -> Args<&'a [u8]> {
        let length = self.u32()? as usize;
        let bytes = self.take(length)?;
        self.take(length.next_multiple_of(4) - length)?;
        Ok(bytes)
    }

    fn time(&mut self) -> Args<i64> {
        let (seconds, nanos) = (self.u32()?, self.u32()?);
        Ok(i64::from(seconds) * 1_000_000_000 + i64::from(nanos))
    }

    fn set(&mut self) -> Args<SetAttr> {
        let mut set = SetAttr::default();
        if self.bool()? {
            set.mode = Some(self.u32()? & 0o7777);
        }
        if self.bool()? {
            set.uid = Some(self.u32()?);
        }
        if self.bool()? {
            set.gid = Some(self.u32()?);
        }
        if self.bool()? {
            set.size = Some(self.u64()?);
        }
        for field in [&mut set.atime, &mut set.mtime] {
            *field = match self.u32()? {
                0 => None,
                1 => Some(SetTime::Now),
                2 => Some(SetTime::At(self.time()?)),
                _ => return Err(Garbage),
            };
        }
        Ok(set)
    }
}

#[derive(Default)]
struct Writer(Vec<u8>);

impl Writer {
    fn u32(&mut self, value: u32) -> &mut Self {
        self.0.extend_from_slice(&value.to_be_bytes());
        self
    }

    fn u64(&mut self, value: u64) -> &mut Self {
        self.0.extend_from_slice(&value.to_be_bytes());
        self
    }

    fn opaque(&mut self, bytes: &[u8]) -> &mut Self {
        self.u32(bytes.len() as u32);
        self.0.extend_from_slice(bytes);
        self.0.resize(self.0.len().next_multiple_of(4), 0);
        self
    }

    fn time(&mut self, nanos: i64) -> &mut Self {
        self.u32(nanos.div_euclid(1_000_000_000) as u32);
        self.u32(nanos.rem_euclid(1_000_000_000) as u32)
    }

    fn attr(&mut self, attr: &Attr) -> &mut Self {
        self.u32(match attr.kind {
            Kind::File => 1,
            Kind::Dir => 2,
            Kind::Block => 3,
            Kind::Char => 4,
            Kind::Symlink => 5,
            Kind::Socket => 6,
            Kind::Fifo => 7,
        });
        let (major, minor) = device_parts(attr.rdev);
        self.u32(attr.mode)
            .u32(attr.nlink)
            .u32(attr.uid)
            .u32(attr.gid);
        self.u64(attr.size)
            .u64(attr.size)
            .u32(major)
            .u32(minor)
            .u64(FSID)
            .u64(attr.ino);
        self.time(attr.atime).time(attr.mtime).time(attr.ctime)
    }

    fn post(&mut self, attr: Option<&Attr>) -> &mut Self {
        match attr {
            Some(attr) => self.u32(1).attr(attr),
            None => self.u32(0),
        }
    }

    /// Weak cache consistency data without the optional earlier attributes.
    fn wcc(&mut self, attr: Option<&Attr>) -> &mut Self {
        self.u32(0).post(attr)
    }
}

const FSID: u64 = s3afs::DEVICE;

fn status(error: Errno) -> u32 {
    match error.0 {
        code @ (libc::EPERM
        | libc::ENOENT
        | libc::EIO
        | libc::ENXIO
        | libc::EACCES
        | libc::EEXIST
        | libc::EXDEV
        | libc::ENODEV
        | libc::ENOTDIR
        | libc::EISDIR
        | libc::EINVAL
        | libc::EFBIG
        | libc::ENOSPC
        | libc::EROFS
        | libc::EMLINK) => code as u32,
        libc::ENAMETOOLONG => 63,
        libc::ENOTEMPTY => 66,
        libc::EDQUOT => 69,
        libc::ESTALE => 70,
        libc::EAGAIN => NOT_SYNC,
        _ => libc::EIO as u32,
    }
}

/// A READDIR cookie that stays valid across changes, restarts and gateways.
/// Entries are listed in inode order, and `copy` separates hard links to the
/// same inode. Cookies 0 to 2 stand for the start, `.` and `..`.
fn cookie(ino: u64, copy: u64) -> u64 {
    ino << 12 | (copy + 3).min(0xfff)
}

fn allowed(cred: &Cred, attr: &Attr, mask: u32) -> Res<()> {
    // The server cannot see opens, so an owner keeps access to a file it may
    // have opened before removing its own permission.
    if attr.kind == Kind::File && cred.uid == attr.uid {
        return Ok(());
    }
    // Reading a program to run it needs only execute permission.
    if mask == READ && attr.kind == Kind::File && cred.granted(attr, EXEC) != 0 {
        return Ok(());
    }
    cred.check(attr, mask)
}

impl Server {
    pub fn new(fs: Fs, root_squash: bool) -> Result<Arc<Self>> {
        let mut verifier = [0; 8];
        getrandom::fill(&mut verifier)?;
        Ok(Arc::new(Self {
            fs,
            root_squash,
            verifier,
            streams: Mutex::new(LruCache::new(1024)),
            listings: Mutex::new(LruCache::new(64)),
            replies: Mutex::new(LruCache::new(4096)),
        }))
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        loop {
            let (stream, address) = listener.accept().await?;
            let server = self.clone();
            tokio::spawn(async move {
                if let Err(error) = server.converse(stream, address).await {
                    tracing::debug!("NFS connection from {address} ended: {error:#}");
                }
            });
        }
    }

    async fn converse(self: Arc<Self>, stream: TcpStream, address: SocketAddr) -> Result<()> {
        stream.set_nodelay(true)?;
        let (mut input, mut output) = stream.into_split();
        let (replies, mut pending) = mpsc::channel::<Bytes>(CONCURRENCY);
        let writer = tokio::spawn(async move {
            while let Some(reply) = pending.recv().await {
                let marker = (reply.len() as u32 | 1 << 31).to_be_bytes();
                output.write_all(&marker).await?;
                output.write_all(&reply).await?;
            }
            Ok::<_, std::io::Error>(())
        });
        let slots = Arc::new(Semaphore::new(CONCURRENCY));
        let result = loop {
            let record = match read_record(&mut input).await {
                Ok(Some(record)) => record,
                Ok(None) => break Ok(()),
                Err(error) => break Err(error),
            };
            let slot = slots.clone().acquire_owned().await?;
            let (server, replies) = (self.clone(), replies.clone());
            tokio::spawn(async move {
                if let Some(reply) = server.call(address, record).await {
                    let _ = replies.send(reply).await;
                }
                drop(slot);
            });
        };
        drop(replies);
        let _ = writer.await?;
        result
    }

    async fn call(&self, address: SocketAddr, record: Bytes) -> Option<Bytes> {
        let mut input = Reader(&record);
        let xid = input.u32().ok()?;
        if input.u32().ok()? != 0 {
            return None;
        }
        let mut reply = Writer::default();
        reply.u32(xid).u32(1);
        let header = (|| {
            let version = input.u32()?;
            let (program, revision, procedure) = (input.u32()?, input.u32()?, input.u32()?);
            let (flavor, credentials) = (input.u32()?, input.opaque()?);
            input.u32()?;
            input.opaque()?;
            Ok::<_, Garbage>((version, program, revision, procedure, flavor, credentials))
        })();
        let (version, program, revision, procedure, flavor, credentials) = header.ok()?;
        if version != 2 {
            // MSG_DENIED, RPC_MISMATCH, supported versions.
            reply.u32(1).u32(0).u32(2).u32(2);
            return Some(reply.0.into());
        }
        // MSG_ACCEPTED with an empty verifier.
        reply.u32(0).u32(0).u32(0);
        if !matches!(program, NFS | MOUNT) {
            reply.u32(1);
            return Some(reply.0.into());
        }
        if revision != 3 {
            reply.u32(2).u32(3).u32(3);
            return Some(reply.0.into());
        }
        let Some(cred) = self.identity(flavor, credentials) else {
            let mut denied = Writer::default();
            // MSG_DENIED, AUTH_ERROR, AUTH_BADCRED.
            denied.u32(xid).u32(1).u32(1).u32(1).u32(1);
            return Some(denied.0.into());
        };
        let arguments = record.slice_ref(input.0);
        // SETATTR to LINK, except WRITE, are not safe to run twice.
        let once = program == NFS && matches!(procedure, 2 | 8..=15);
        let key = (address.ip(), xid, procedure, crc32c::crc32c(&arguments));
        if once {
            if let Some(reply) = self.replies.lock().get(&key) {
                return Some(reply.clone());
            }
        }
        reply.u32(0);
        let start = reply.0.len();
        let result = match program {
            MOUNT => self.mount(procedure, &arguments, &mut reply),
            _ => self.nfs(procedure, &cred, &arguments, &mut reply).await,
        };
        match result {
            Ok(true) => {}
            Ok(false) => {
                reply.0.truncate(start - 4);
                reply.u32(3);
            }
            Err(Garbage) => {
                reply.0.truncate(start - 4);
                reply.u32(4);
            }
        }
        let reply = Bytes::from(reply.0);
        if once {
            self.replies.lock().insert(key, reply.clone());
        }
        Some(reply)
    }

    fn identity(&self, flavor: u32, credentials: &[u8]) -> Option<Cred> {
        const NOBODY: u32 = 65534;
        let squash = |id: u32| {
            if id == 0 && self.root_squash {
                NOBODY
            } else {
                id
            }
        };
        match flavor {
            0 => Some(Cred::new(NOBODY, NOBODY, [].into())),
            1 => {
                let mut input = Reader(credentials);
                let parsed = (|| {
                    input.u32()?;
                    input.opaque()?;
                    let (uid, gid, count) = (input.u32()?, input.u32()?, input.u32()?);
                    if count > 16 {
                        return Err(Garbage);
                    }
                    let groups: Args<Vec<u32>> = (0..count).map(|_| input.u32()).collect();
                    Ok((uid, gid, groups?))
                })();
                let (uid, gid, groups) = parsed.ok()?;
                let groups: Vec<_> = groups.into_iter().map(squash).collect();
                Some(Cred::new(squash(uid), squash(gid), groups.into()))
            }
            _ => None,
        }
    }

    fn file_handle(&self, ino: u64) -> [u8; 24] {
        let mut handle = [0; 24];
        handle[..16].copy_from_slice(&self.fs.volume.format.uuid);
        handle[16..].copy_from_slice(&ino.to_be_bytes());
        handle
    }

    fn mount(&self, procedure: u32, arguments: &[u8], reply: &mut Writer) -> Args<bool> {
        let mut input = Reader(arguments);
        match procedure {
            0 | 4 => {}
            1 => {
                let path = input.opaque()?;
                if path.iter().any(|byte| *byte != b'/') {
                    reply.u32(libc::ENOENT as u32);
                } else {
                    // Accept AUTH_SYS.
                    reply.u32(0).opaque(&self.file_handle(ROOT)).u32(1).u32(1);
                }
            }
            2 => drop(reply.u32(0)),
            3 => drop(input.opaque()?),
            5 => drop(reply.u32(1).opaque(b"/").u32(0).u32(0)),
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// Decode a handle, or fail with the NFS status to return.
    fn inode(&self, handle: &[u8]) -> Result<u64, u32> {
        let (uuid, ino) = handle.split_at_checked(16).ok_or(BAD_HANDLE)?;
        let ino = ino.try_into().map_err(|_| BAD_HANDLE)?;
        if uuid != self.fs.volume.format.uuid {
            return Err(libc::ESTALE as u32);
        }
        Ok(u64::from_be_bytes(ino))
    }

    fn attr(&self, ino: u64) -> Option<Attr> {
        self.fs.cached_attr(ino).ok()
    }

    /// Possibly stale attributes, for checks that a later step confirms.
    async fn known(&self, ino: u64) -> Res<Attr> {
        match self.fs.cached_attr(ino) {
            Ok(attr) => Ok(attr),
            // Another gateway may have just created it.
            Err(_) => self.fs.getattr(ino).await,
        }
    }

    async fn nfs(
        &self,
        procedure: u32,
        cred: &Cred,
        arguments: &Bytes,
        reply: &mut Writer,
    ) -> Args<bool> {
        let mut input = Reader(arguments);
        let start = reply.0.len();
        if procedure == 0 {
            return Ok(true);
        }
        if procedure > 21 {
            return Ok(false);
        }
        let handle = input.opaque()?;
        let ino = match self.inode(handle) {
            Ok(ino) => ino,
            Err(code) => {
                reply.u32(code);
                failure(procedure, reply);
                return Ok(true);
            }
        };
        let outcome = self
            .procedure(procedure, cred, ino, &mut input, arguments, reply)
            .await?;
        if let Err(code) = outcome {
            reply.0.truncate(start);
            reply.u32(code);
            match procedure {
                // Attributes help a client revalidate after a refused change.
                2 | 7..=13 | 21 => drop(reply.wcc(self.attr(ino).as_ref())),
                1 => {}
                14 => drop(reply.wcc(self.attr(ino).as_ref()).wcc(None)),
                15 => drop(reply.post(self.attr(ino).as_ref()).wcc(None)),
                _ => drop(reply.post(self.attr(ino).as_ref())),
            }
        }
        Ok(true)
    }

    async fn procedure(
        &self,
        procedure: u32,
        cred: &Cred,
        ino: u64,
        input: &mut Reader<'_>,
        arguments: &Bytes,
        reply: &mut Writer,
    ) -> Args<Result<(), u32>> {
        let fs = &self.fs;
        macro_rules! check {
            ($result:expr) => {
                match $result {
                    Ok(value) => value,
                    Err(error) => return Ok(Err(status(error))),
                }
            };
        }
        match procedure {
            // GETATTR
            1 => {
                let attr = check!(fs.getattr(ino).await);
                reply.u32(0).attr(&attr);
            }
            // SETATTR
            2 => {
                let set = input.set()?;
                let guard = if input.bool()? {
                    Some(input.time()?)
                } else {
                    None
                };
                let attr = check!(fs.getattr(ino).await);
                let owner = attr.uid == cred.uid;
                let attr = check!(fs.setattr(cred, ino, set, owner, guard).await);
                reply.u32(0).wcc(Some(&attr));
            }
            // LOOKUP
            3 => {
                let name = input.opaque()?;
                let attr = check!(fs.lookup(cred, ino, name).await);
                reply
                    .u32(0)
                    .opaque(&self.file_handle(attr.ino))
                    .post(Some(&attr));
                reply.post(self.attr(ino).as_ref());
            }
            // ACCESS
            4 => {
                let wanted = input.u32()?;
                let attr = check!(fs.getattr(ino).await);
                let mode = cred.granted(&attr, READ | WRITE | EXEC);
                let mut granted = 0;
                if mode & READ != 0 {
                    granted |= 0x01;
                }
                if mode & WRITE != 0 {
                    // MODIFY and EXTEND, and DELETE within directories.
                    granted |= 0x0c | if attr.kind == Kind::Dir { 0x10 } else { 0 };
                }
                if mode & EXEC != 0 {
                    granted |= if attr.kind == Kind::Dir { 0x02 } else { 0x20 };
                }
                reply.u32(0).post(Some(&attr)).u32(granted & wanted);
            }
            // READLINK
            5 => {
                let target = check!(fs.readlink(ino).await);
                reply.u32(0).post(self.attr(ino).as_ref()).opaque(&target);
            }
            // READ
            6 => {
                let (offset, count) = (input.u64()?, input.u32()?.min(MAX_TRANSFER));
                let stream = {
                    let mut streams = self.streams.lock();
                    streams.entry(ino).or_insert_with(Arc::default).clone()
                };
                let attr = check!(self.known(ino).await);
                check!(allowed(cred, &attr, READ));
                if attr.kind != Kind::File {
                    return Ok(Err(libc::EINVAL as u32));
                }
                let bytes = check!(fs.read(ino, offset, count as usize, Some(&stream)).await);
                let attr = check!(fs.cached_attr(ino));
                // The mode may have changed in what the read just replayed.
                check!(allowed(cred, &attr, READ));
                let end = offset.saturating_add(bytes.len() as u64) >= attr.size;
                reply.0.reserve(bytes.len() + 128);
                reply.u32(0).post(Some(&attr)).u32(bytes.len() as u32);
                reply.u32(end.into()).opaque(&bytes);
            }
            // WRITE
            7 => {
                let (offset, count, stable) = (input.u64()?, input.u32()?, input.u32()?);
                let data = input.opaque()?;
                if data.len() != count as usize {
                    return Err(Garbage);
                }
                let attr = check!(self.known(ino).await);
                check!(allowed(cred, &attr, WRITE));
                if attr.kind != Kind::File {
                    return Ok(Err(libc::EINVAL as u32));
                }
                let options = WriteOptions {
                    behind: stable == 0,
                    lease: fs.volume.lease(),
                    clear_ids: cred.uid != 0 && attr.mode & 0o6000 != 0,
                    ..WriteOptions::at(offset)
                };
                let (_, count) = check!(fs.write(ino, arguments.slice_ref(data), options).await);
                // Buffered bytes are not in the attributes yet.
                let attr = self.attr(ino).filter(|_| stable != 0);
                reply.u32(0).wcc(attr.as_ref()).u32(count as u32);
                reply.u32(if stable == 0 { 0 } else { 2 });
                reply.0.extend_from_slice(&self.verifier);
            }
            // CREATE
            8 => {
                let name = input.opaque()?;
                let mode = input.u32()?;
                let (mut set, verifier) = match mode {
                    0 | 1 => (input.set()?, None),
                    2 => (SetAttr::default(), Some(input.u64()?)),
                    _ => return Err(Garbage),
                };
                let permissions = set.mode.take().unwrap_or(0o600);
                let created = match fs.create_tag(cred, ino, name, permissions, true).await {
                    Ok(Some(tag)) => Ok(tag),
                    Ok(None) => fs.create(cred, ino, name, New::File, permissions).await,
                    Err(code) => Err(code),
                };
                let attr = match (created, verifier) {
                    (Ok(attr), None) => {
                        // The creator may set a size whatever the mode allows.
                        if set == SetAttr::default() {
                            attr
                        } else {
                            check!(fs.setattr(cred, attr.ino, set, true, None).await)
                        }
                    }
                    (Ok(attr), Some(verifier)) => {
                        // Keep the verifier in the times until the client
                        // sets them, to recognize a retry.
                        let set = SetAttr {
                            atime: Some(SetTime::At((verifier >> 32) as i64)),
                            mtime: Some(SetTime::At(verifier as u32 as i64)),
                            ..SetAttr::default()
                        };
                        check!(fs.setattr(cred, attr.ino, set, true, None).await)
                    }
                    (Err(Errno(libc::EEXIST)), verifier) if mode != 1 => {
                        let attr = check!(fs.lookup(cred, ino, name).await);
                        match verifier {
                            Some(verifier) => {
                                let times = ((verifier >> 32) as i64, verifier as u32 as i64);
                                if (attr.atime, attr.mtime) != times {
                                    return Ok(Err(libc::EEXIST as u32));
                                }
                                attr
                            }
                            None if attr.kind != Kind::File => {
                                return Ok(Err(libc::EEXIST as u32));
                            }
                            None if set.size.is_some() => {
                                let size = SetAttr {
                                    size: set.size,
                                    ..SetAttr::default()
                                };
                                check!(fs.setattr(cred, attr.ino, size, false, None).await)
                            }
                            None => attr,
                        }
                    }
                    (Err(error), _) => return Ok(Err(status(error))),
                };
                self.created(ino, &attr, reply);
            }
            // MKDIR
            9 => {
                let name = input.opaque()?;
                let mode = input.set()?.mode.unwrap_or(0o755);
                let attr = check!(fs.create(cred, ino, name, New::Dir, mode).await);
                self.created(ino, &attr, reply);
            }
            // SYMLINK
            10 => {
                let name = input.opaque()?;
                input.set()?;
                let new = New::Symlink(input.opaque()?.to_vec());
                let attr = check!(fs.create(cred, ino, name, new, 0o777).await);
                self.created(ino, &attr, reply);
            }
            // MKNOD
            11 => {
                let (name, kind) = (input.opaque()?, input.u32()?);
                let kind = match kind {
                    3 => Kind::Block,
                    4 => Kind::Char,
                    6 => Kind::Socket,
                    7 => Kind::Fifo,
                    _ => return Ok(Err(BAD_TYPE)),
                };
                let mode = input.set()?.mode.unwrap_or(0o600);
                let number = match kind {
                    Kind::Block | Kind::Char => device(input.u32()?, input.u32()?),
                    _ => Some(0),
                };
                let new = New::Special(kind, check!(number.ok_or(Errno(libc::EINVAL))));
                let attr = check!(fs.create(cred, ino, name, new, mode).await);
                self.created(ino, &attr, reply);
            }
            // REMOVE and RMDIR
            12 | 13 => {
                let name = input.opaque()?;
                check!(fs.unlink(cred, ino, name, procedure == 13).await);
                reply.u32(0).wcc(self.attr(ino).as_ref());
            }
            // RENAME
            14 => {
                let name = input.opaque()?;
                let (handle, new_name) = (input.opaque()?, input.opaque()?);
                let to = match self.inode(handle) {
                    Ok(to) => to,
                    Err(code) => return Ok(Err(code)),
                };
                check!(fs.rename(cred, (ino, name), (to, new_name), false).await);
                reply
                    .u32(0)
                    .wcc(self.attr(ino).as_ref())
                    .wcc(self.attr(to).as_ref());
            }
            // LINK
            15 => {
                let (handle, name) = (input.opaque()?, input.opaque()?);
                let dir = match self.inode(handle) {
                    Ok(dir) => dir,
                    Err(code) => return Ok(Err(code)),
                };
                let attr = check!(fs.link(cred, ino, dir, name).await);
                reply.u32(0).post(Some(&attr)).wcc(self.attr(dir).as_ref());
            }
            // READDIR and READDIRPLUS
            16 | 17 => {
                let plus = procedure == 17;
                let position = input.u64()?;
                input.u64()?;
                let mut limit = input.u32()?;
                if plus {
                    limit = input.u32()?;
                }
                let attr = check!(fs.getattr(ino).await);
                check!(cred.check(&attr, READ));
                let entries = check!(self.listing(&attr).await);
                if position > 2 && position & 0xfff < 3 {
                    return Ok(Err(BAD_COOKIE));
                }
                let first = entries.partition_point(|(cookie, _)| *cookie <= position);
                reply.u32(0).post(Some(&attr)).u64(0);
                let limit = reply.0.len() + (limit.min(MAX_TRANSFER) as usize).saturating_sub(128);
                let mut rest = entries[first..].iter().peekable();
                while let Some((cookie, entry)) = rest.peek() {
                    let size =
                        24 + entry.name.len().next_multiple_of(4) + if plus { 120 } else { 0 };
                    if reply.0.len() + size > limit {
                        break;
                    }
                    reply.u32(1).u64(entry.ino).opaque(&entry.name).u64(*cookie);
                    if plus {
                        reply.post(self.attr(entry.ino).as_ref());
                        reply.u32(1).opaque(&self.file_handle(entry.ino));
                    }
                    rest.next();
                }
                let done = rest.peek().is_none();
                if !done && rest.len() == entries.len() - first {
                    return Ok(Err(TOO_SMALL));
                }
                reply.u32(0).u32(done.into());
            }
            // FSSTAT
            18 => {
                let stat = check!(fs.statfs().await);
                let free = stat.capacity.saturating_sub(stat.used);
                let inodes = stat.max_inodes.saturating_sub(stat.inodes);
                reply.u32(0).post(self.attr(ino).as_ref());
                reply.u64(stat.capacity).u64(free).u64(free);
                reply.u64(stat.max_inodes).u64(inodes).u64(inodes).u32(0);
            }
            // FSINFO
            19 => {
                let attr = check!(fs.getattr(ino).await);
                reply.u32(0).post(Some(&attr));
                reply.u32(MAX_TRANSFER).u32(MAX_TRANSFER).u32(4096);
                reply
                    .u32(MAX_TRANSFER)
                    .u32(MAX_TRANSFER)
                    .u32(4096)
                    .u32(128 * 1024);
                // Hard links, symbolic links, uniform PATHCONF, settable times.
                reply.u64(i64::MAX as u64).u32(0).u32(1).u32(0x1b);
            }
            // PATHCONF
            20 => {
                let attr = check!(fs.getattr(ino).await);
                reply.u32(0).post(Some(&attr));
                reply.u32(u32::MAX).u32(255).u32(1).u32(1).u32(0).u32(1);
            }
            // COMMIT
            21 => {
                check!(fs.flush(ino).await);
                let attr = check!(fs.cached_attr(ino));
                reply.u32(0).wcc(Some(&attr));
                reply.0.extend_from_slice(&self.verifier);
            }
            _ => unreachable!("procedures are range-checked"),
        }
        Ok(Ok(()))
    }

    fn created(&self, parent: u64, attr: &Attr, reply: &mut Writer) {
        reply.u32(0).u32(1).opaque(&self.file_handle(attr.ino));
        reply.post(Some(attr)).wcc(self.attr(parent).as_ref());
    }

    /// Directory entries ordered by their cookies.
    async fn listing(&self, attr: &Attr) -> Res<Listing> {
        let key = (attr.ino, attr.version);
        if let Some(found) = self.listings.lock().get(&key) {
            return Ok(found.clone());
        }
        let mut entries = self.fs.list(attr.ino).await?;
        entries[2..].sort_by(|a, b| (a.ino, &a.name).cmp(&(b.ino, &b.name)));
        let mut listing: Vec<(u64, Entry)> = Vec::with_capacity(entries.len());
        let mut copy = 0;
        for (index, entry) in entries.into_iter().enumerate() {
            let repeated = index > 2 && listing[index - 1].1.ino == entry.ino;
            copy = if repeated { copy + 1 } else { 0 };
            let cookie = if index < 2 {
                index as u64 + 1
            } else {
                cookie(entry.ino, copy)
            };
            listing.push((cookie, entry));
        }
        let listing = Arc::new(listing);
        self.listings.lock().insert(key, listing.clone());
        Ok(listing)
    }
}

/// The body that follows an error status when no handle could be decoded.
fn failure(procedure: u32, reply: &mut Writer) {
    let words = match procedure {
        1 => 0,
        2 | 7..=13 | 21 => 2,
        14 => 4,
        15 => 3,
        _ => 1,
    };
    for _ in 0..words {
        reply.u32(0);
    }
}

async fn read_record(input: &mut (impl AsyncReadExt + Unpin)) -> Result<Option<Bytes>> {
    let mut record = Vec::new();
    loop {
        let mut marker = [0; 4];
        if let Err(error) = input.read_exact(&mut marker).await {
            let clean = record.is_empty() && error.kind() == std::io::ErrorKind::UnexpectedEof;
            return if clean { Ok(None) } else { Err(error.into()) };
        }
        let marker = u32::from_be_bytes(marker);
        let length = (marker & !(1 << 31)) as usize;
        ensure!(record.len() + length <= MAX_RECORD, "oversized RPC record");
        record.reserve(length);
        let mut part = input.take(length as u64);
        let end = record.len() + length;
        while record.len() < end {
            let count = part.read_buf(&mut record).await?;
            ensure!(count > 0, "incomplete RPC record");
        }
        if marker >> 31 == 1 {
            return Ok(Some(record.into()));
        }
    }
}

/// Bind the NFS listener.
pub async fn listen(address: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .with_context(|| format!("listen for NFS on {address}"))
}
