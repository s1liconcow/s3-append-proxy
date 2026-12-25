//! Evaluation of filesystem mutations against a committed catalog.
//!
//! An operation runs inside a transaction at a known revision. It either
//! fails with an errno and leaves no edits, or its edits publish atomically
//! with the rest of the batch.

use crate::{
    catalog::{Blob, Txn},
    model::*,
    store,
};
use bytes::Bytes;
use s3afs::protocol::{Attr, Kind, Lock, LockKind, SetAttr, SetTime};
use std::sync::Arc;

/// A Linux error number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}", std::io::Error::from_raw_os_error(*.0))]
pub struct Errno(pub i32);

pub type Res<T> = Result<T, Errno>;

pub fn fail<T>(code: i32) -> Res<T> {
    Err(Errno(code))
}

impl From<anyhow::Error> for Errno {
    fn from(error: anyhow::Error) -> Self {
        if let Some(errno) = error.downcast_ref::<Errno>() {
            return *errno;
        }
        tracing::error!("{error:#}");
        Errno(store::errno(&error))
    }
}

/// The caller's identity.
#[derive(Clone, Debug)]
pub struct Cred {
    pub uid: u32,
    pub gid: u32,
    pub groups: Arc<[u32]>,
    /// The kernel already checked permissions, so only record ownership.
    pub checked: bool,
    /// Changing contents leaves the set-ID bits of a file alone.
    pub keeps_ids: bool,
}

pub const READ: u32 = 4;
pub const WRITE: u32 = 2;
pub const EXEC: u32 = 1;

impl Cred {
    pub fn root() -> Self {
        Self::new(0, 0, [].into())
    }

    pub fn new(uid: u32, gid: u32, groups: Arc<[u32]>) -> Self {
        Self {
            uid,
            gid,
            groups,
            checked: false,
            keeps_ids: uid == 0,
        }
    }

    pub fn privileged(&self) -> bool {
        self.checked || self.uid == 0
    }

    pub(crate) fn member(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.contains(&gid)
    }

    /// The subset of `mask` that the mode bits grant.
    pub fn granted(&self, attr: &Attr, mask: u32) -> u32 {
        if self.privileged() {
            let runnable = attr.kind == Kind::Dir || attr.mode & 0o111 != 0 || self.checked;
            return if runnable { mask } else { mask & !EXEC };
        }
        let shift = if self.uid == attr.uid {
            6
        } else if self.member(attr.gid) {
            3
        } else {
            0
        };
        attr.mode >> shift & 7 & mask
    }

    pub fn check(&self, attr: &Attr, mask: u32) -> Res<()> {
        if self.granted(attr, mask) == mask {
            Ok(())
        } else {
            fail(libc::EACCES)
        }
    }

    fn owns(&self, inode: &Inode) -> Res<()> {
        if self.privileged() || self.uid == inode.uid {
            Ok(())
        } else {
            fail(libc::EPERM)
        }
    }
}

pub enum New {
    File,
    Dir,
    Symlink(Vec<u8>),
    /// A fifo, a socket, or a device with this number.
    Special(Kind, u32),
}

pub enum Payload {
    /// Published inside the journal frame.
    Inline(Bytes, u32),
    /// Already durable in packs.
    Stored(Vec<Extent>),
}

pub enum Op {
    Create {
        cred: Cred,
        parent: u64,
        name: Vec<u8>,
        new: New,
        mode: u32,
        exclusive: bool,
        truncate: bool,
    },
    Link {
        cred: Cred,
        ino: u64,
        parent: u64,
        name: Vec<u8>,
    },
    Unlink {
        cred: Cred,
        parent: u64,
        name: Vec<u8>,
        dir: bool,
    },
    Rename {
        cred: Cred,
        from: (u64, Vec<u8>),
        to: (u64, Vec<u8>),
        noreplace: bool,
    },
    SetAttr {
        cred: Cred,
        ino: u64,
        set: SetAttr,
        /// An open handle already granted write access.
        writable: bool,
        /// Reject the change unless this is still the change time.
        guard: Option<i64>,
    },
    Write {
        ino: u64,
        /// End of file when absent.
        at: Option<u64>,
        data: Payload,
        len: u64,
        /// Hashes of an idempotency key and of the intent it stands for.
        receipt: Option<([u8; 32], [u8; 32])>,
        clear_ids: bool,
    },
    /// Make a byte range part of the file, or read as zeros. The volume counts
    /// the whole size of a file as used, so there are no blocks to reserve.
    Allocate {
        ino: u64,
        start: u64,
        end: u64,
        /// Discard what the range holds.
        clear: bool,
        /// Let the file grow to the end of the range.
        grow: bool,
        /// Clear set-ID bits, for a caller with this group.
        clear_ids: Option<u32>,
    },
    /// Replace the storage of a byte range without changing its contents.
    Repack {
        ino: u64,
        old: Vec<(u64, Extent)>,
        new: Vec<(u64, Extent)>,
    },
    Lock {
        ino: u64,
        lock: Lock,
    },
    Renew,
    /// Record a read grant, if the gateway still wants one.
    Grant,
    /// Delete this gateway's grant if it was revoked, or in any case.
    Yield {
        always: bool,
    },
    Fence {
        session: u64,
        seen: Session,
    },
    Leave,
    Reap,
    ExpireReceipts {
        before: i64,
    },
}

impl Op {
    /// Whether the operation relies on a lease granted earlier.
    pub fn leased(&self) -> bool {
        matches!(
            self,
            Op::Write { .. } | Op::Allocate { .. } | Op::Lock { .. }
        )
    }

    pub fn weight(&self) -> usize {
        match self {
            Op::Write {
                data: Payload::Inline(data, _),
                ..
            } => data.len() + 256,
            Op::Write {
                data: Payload::Stored(extents),
                ..
            } => extents.len() * 384 + 256,
            Op::Repack { old, new, .. } => (old.len() + new.len()) * 64 + new.len() * 320,
            Op::Reap | Op::ExpireReceipts { .. } => 128 * 1024,
            _ => 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Out {
    Done,
    /// The inode, and whether this operation created it.
    Node(Attr, bool),
    Wrote {
        start: u64,
        count: u64,
    },
    Conflict(Lock),
}

#[derive(Clone, Copy)]
pub struct Terms {
    pub term: u32,
    pub lent: u32,
}

pub struct Context<'a> {
    pub now: i64,
    pub revision: u64,
    pub session: u64,
    pub open: &'a dyn Fn(u64) -> bool,
    /// The terms of the read grant that this gateway wants.
    pub grant: Option<Terms>,
    pub max_bytes: u64,
    pub max_inodes: u64,
    pub epoch: u64,
    /// Object offset at which this frame's inline bytes start.
    pub inline_base: u64,
    pub inline: Vec<Bytes>,
    pub inline_len: u64,
    /// Set when an inode lost its last name.
    pub orphaned: bool,
}

pub fn read_inode(txn: &Txn, ino: u64) -> Res<Inode> {
    match txn.get(&inode_key(ino)) {
        Some(value) => Ok(decode(value)?),
        None => fail(libc::ESTALE),
    }
}

/// Read a directory in order to change its entries.
fn read_dir(txn: &Txn, ino: u64) -> Res<Inode> {
    let inode = read_inode(txn, ino)?;
    if inode.kind != Kind::Dir {
        return fail(libc::ENOTDIR);
    }
    // Someone still has it open, but it was removed.
    if inode.nlink == 0 {
        return fail(libc::ENOENT);
    }
    Ok(inode)
}

fn child(txn: &Txn, parent: u64, name: &[u8]) -> Res<Option<(u64, Kind)>> {
    Ok(match txn.get(&dentry_key(parent, name)) {
        Some(value) => Some(decode_dentry(value)?),
        None => None,
    })
}

fn put_inode(txn: &mut Txn, ino: u64, inode: &Inode) {
    txn.put(inode_key(ino), encode(inode));
}

fn control(txn: &Txn) -> Res<Control> {
    let value = txn.get(&control_key()).ok_or(Errno(libc::EIO))?;
    Ok(decode(value)?)
}

pub fn valid_name(name: &[u8]) -> Res<()> {
    if name.len() > MAX_NAME {
        return fail(libc::ENAMETOOLONG);
    }
    if name.is_empty() {
        return fail(libc::ENOENT);
    }
    if name == b"." || name == b".." || name.iter().any(|b| matches!(b, 0 | b'/')) {
        return fail(libc::EINVAL);
    }
    Ok(())
}

fn touch(inode: &mut Inode, now: i64) {
    inode.mtime = now;
    inode.ctime = now;
    inode.version += 1;
}

/// New contents must not run with the rights of the file's owner or group.
/// Without permission to execute, the set-group-ID bit gives none.
fn drop_ids(inode: &mut Inode) {
    inode.mode &= !0o4000;
    if inode.mode & 0o010 != 0 {
        inode.mode &= !0o2000;
    }
}

/// Charge a change in file size against the volume quota.
fn charge(txn: &mut Txn, context: &Context, old: u64, new: u64) -> Res<()> {
    if old == new {
        return Ok(());
    }
    let mut total = control(txn)?;
    let bytes = (total.bytes - old)
        .checked_add(new)
        .ok_or(Errno(libc::EFBIG))?;
    if new > old && new > context.max_bytes {
        // Not even an empty volume could hold this file.
        return fail(libc::EFBIG);
    }
    if new > old && bytes > context.max_bytes {
        return fail(libc::EDQUOT);
    }
    total.bytes = bytes;
    txn.put(control_key(), encode(&total));
    Ok(())
}

/// Remove stored bytes in `start..end`, keeping the rest of crossing extents.
fn punch(txn: &mut Txn, ino: u64, start: u64, end: u64) -> Res<()> {
    let split = |key: &Blob, value: &Blob| -> Res<(u64, Extent)> {
        Ok((key_tail(key), Extent::decode(value)?))
    };
    if let Some((key, value)) = txn.last(&extent_key(ino, 0), &extent_key(ino, start)) {
        let (at, extent) = split(&key, &value)?;
        let stop = at + u64::from(extent.len);
        if stop > start {
            let left = extent.slice(0, (start - at) as u32);
            txn.put(key, left.encode());
            if stop > end {
                let right = extent.slice((end - at) as u32, extent.len);
                txn.put(extent_key(ino, end), right.encode());
                return Ok(());
            }
        }
    }
    let (low, high) = (extent_key(ino, start), extent_key(ino, end));
    if let Some((key, value)) = txn.last(&low, &high) {
        let (at, extent) = split(&key, &value)?;
        let stop = at + u64::from(extent.len);
        if stop > end {
            let right = extent.slice((end - at) as u32, extent.len);
            txn.put(extent_key(ino, end), right.encode());
        }
        if key[..] == low[..] || txn.range(&low, &key).next().is_none() {
            txn.remove(&key);
        } else {
            txn.remove_range(&low, &high);
        }
    }
    Ok(())
}

fn resize(txn: &mut Txn, context: &Context, ino: u64, inode: &mut Inode, size: u64) -> Res<()> {
    if size > i64::MAX as u64 {
        return fail(libc::EFBIG);
    }
    charge(txn, context, inode.size, size)?;
    if size < inode.size {
        punch(txn, ino, size, u64::MAX)?;
    }
    inode.size = size;
    Ok(())
}

/// Unlinking in a sticky directory needs ownership of the entry or directory.
fn removable(cred: &Cred, dir: &Inode, dir_ino: u64, victim: &Inode) -> Res<()> {
    cred.check(&dir.attr(dir_ino), WRITE | EXEC)?;
    if dir.mode & 0o1000 != 0 && !cred.privileged() && cred.uid != dir.uid && cred.uid != victim.uid
    {
        return fail(libc::EPERM);
    }
    Ok(())
}

fn drop_link(txn: &mut Txn, context: &mut Context, ino: u64, inode: &mut Inode) {
    // The last name of a directory takes its own `.` along.
    inode.nlink = match inode.kind {
        Kind::Dir => 0,
        _ => inode.nlink - 1,
    };
    inode.ctime = context.now;
    inode.version += 1;
    if inode.nlink == 0 {
        txn.put(orphan_key(ino), encode(&context.revision));
        context.orphaned = true;
    }
    put_inode(txn, ino, inode);
}

fn is_empty(txn: &Txn, ino: u64) -> bool {
    let (low, high) = dentries(ino);
    let empty = txn.range(&low, &high).next().is_none();
    empty
}

impl Op {
    pub fn eval(&self, txn: &mut Txn, context: &mut Context) -> Res<Out> {
        match self {
            Op::Create {
                cred,
                parent,
                name,
                new,
                mode,
                exclusive,
                truncate,
            } => {
                valid_name(name)?;
                let mut dir = read_dir(txn, *parent)?;
                cred.check(&dir.attr(*parent), EXEC)?;
                if let Some((ino, _)) = child(txn, *parent, name)? {
                    if *exclusive {
                        return fail(libc::EEXIST);
                    }
                    let mut inode = read_inode(txn, ino)?;
                    if *truncate && inode.kind == Kind::File {
                        cred.check(&inode.attr(ino), WRITE)?;
                        resize(txn, context, ino, &mut inode, 0)?;
                        if !cred.keeps_ids {
                            drop_ids(&mut inode);
                        }
                        touch(&mut inode, context.now);
                        put_inode(txn, ino, &inode);
                    }
                    return Ok(Out::Node(inode.attr(ino), false));
                }
                cred.check(&dir.attr(*parent), WRITE)?;
                let mut total = control(txn)?;
                if total.inodes >= context.max_inodes {
                    return fail(libc::EDQUOT);
                }
                let ino = total.next_ino;
                total.next_ino += 1;
                total.inodes += 1;
                txn.put(control_key(), encode(&total));
                let mut rdev = None;
                let inherit = dir.mode & 0o2000 != 0;
                let (kind, mode, symlink) = match new {
                    New::File => (Kind::File, *mode & 0o7777, vec![]),
                    New::Dir => (
                        Kind::Dir,
                        *mode & 0o7777 | if inherit { 0o2000 } else { 0 },
                        vec![],
                    ),
                    New::Symlink(target) => {
                        if target.is_empty() {
                            return fail(libc::ENOENT);
                        }
                        if target.len() > MAX_PATH {
                            return fail(libc::ENAMETOOLONG);
                        }
                        (Kind::Symlink, 0o777, target.clone())
                    }
                    New::Special(kind, number) => {
                        if matches!(kind, Kind::Char | Kind::Block) {
                            if !cred.privileged() {
                                return fail(libc::EPERM);
                            }
                            rdev = Some(*number);
                        }
                        (*kind, *mode & 0o7777, vec![])
                    }
                };
                let inode = Inode {
                    kind,
                    mode,
                    uid: cred.uid,
                    gid: if inherit { dir.gid } else { cred.gid },
                    nlink: if kind == Kind::Dir { 2 } else { 1 },
                    size: 0,
                    atime: context.now,
                    mtime: context.now,
                    ctime: context.now,
                    version: 1,
                    parent: if kind == Kind::Dir { *parent } else { 0 },
                    symlink,
                    rdev,
                };
                put_inode(txn, ino, &inode);
                txn.put(dentry_key(*parent, name), encode_dentry(ino, kind));
                if kind == Kind::Dir {
                    dir.nlink += 1;
                }
                touch(&mut dir, context.now);
                put_inode(txn, *parent, &dir);
                Ok(Out::Node(inode.attr(ino), true))
            }
            Op::Link {
                cred,
                ino,
                parent,
                name,
            } => {
                valid_name(name)?;
                let mut dir = read_dir(txn, *parent)?;
                let mut inode = read_inode(txn, *ino)?;
                if inode.kind == Kind::Dir {
                    return fail(libc::EPERM);
                }
                if inode.nlink == 0 {
                    return fail(libc::ENOENT);
                }
                if child(txn, *parent, name)?.is_some() {
                    return fail(libc::EEXIST);
                }
                cred.check(&dir.attr(*parent), WRITE | EXEC)?;
                if inode.nlink == u32::MAX {
                    return fail(libc::EMLINK);
                }
                inode.nlink += 1;
                inode.ctime = context.now;
                inode.version += 1;
                put_inode(txn, *ino, &inode);
                txn.put(dentry_key(*parent, name), encode_dentry(*ino, inode.kind));
                touch(&mut dir, context.now);
                put_inode(txn, *parent, &dir);
                Ok(Out::Node(inode.attr(*ino), true))
            }
            Op::Unlink {
                cred,
                parent,
                name,
                dir: want_dir,
            } => {
                valid_name(name)?;
                let mut dir = read_dir(txn, *parent)?;
                cred.check(&dir.attr(*parent), EXEC)?;
                let (ino, kind) = child(txn, *parent, name)?.ok_or(Errno(libc::ENOENT))?;
                let mut inode = read_inode(txn, ino)?;
                removable(cred, &dir, *parent, &inode)?;
                match (kind, want_dir) {
                    (Kind::Dir, true) => {
                        if !is_empty(txn, ino) {
                            return fail(libc::ENOTEMPTY);
                        }
                        drop_link(txn, context, ino, &mut inode);
                        dir.nlink -= 1;
                    }
                    (Kind::Dir, false) => return fail(libc::EISDIR),
                    (_, true) => return fail(libc::ENOTDIR),
                    (_, false) => drop_link(txn, context, ino, &mut inode),
                }
                txn.remove(&dentry_key(*parent, name));
                touch(&mut dir, context.now);
                put_inode(txn, *parent, &dir);
                Ok(Out::Done)
            }
            Op::Rename {
                cred,
                from,
                to,
                noreplace,
            } => rename(txn, context, cred, from, to, *noreplace),
            Op::SetAttr {
                cred,
                ino,
                set,
                writable,
                guard,
            } => {
                let mut inode = read_inode(txn, *ino)?;
                if guard.is_some_and(|time| time != inode.ctime) {
                    return fail(libc::EAGAIN);
                }
                if let Some(size) = set.size {
                    match inode.kind {
                        Kind::File => {}
                        Kind::Dir => return fail(libc::EISDIR),
                        _ => return fail(libc::EINVAL),
                    }
                    if !writable {
                        cred.check(&inode.attr(*ino), WRITE)?;
                    }
                    resize(txn, context, *ino, &mut inode, size)?;
                    inode.mtime = context.now;
                    if !cred.keeps_ids {
                        drop_ids(&mut inode);
                    }
                }
                if let Some(mode) = set.mode {
                    cred.owns(&inode)?;
                    inode.mode = mode & 0o7777;
                    if !cred.privileged() && !cred.member(inode.gid) {
                        inode.mode &= !0o2000;
                    }
                }
                let uid = set.uid.filter(|uid| *uid != inode.uid);
                let gid = set.gid.filter(|gid| *gid != inode.gid);
                if (set.uid.is_some() || set.gid.is_some()) && !cred.privileged() {
                    cred.owns(&inode)?;
                    if uid.is_some() || gid.is_some_and(|gid| !cred.member(gid)) {
                        return fail(libc::EPERM);
                    }
                }
                if (set.uid.is_some() || set.gid.is_some()) && inode.kind != Kind::Dir {
                    // The new owner did not ask for this, whoever makes the change.
                    drop_ids(&mut inode);
                }
                inode.uid = uid.unwrap_or(inode.uid);
                inode.gid = gid.unwrap_or(inode.gid);
                let before = read_inode(txn, *ino)?;
                let time = |set: Option<SetTime>, old: i64| match set {
                    None => Ok::<_, Errno>(old),
                    Some(SetTime::Now) if cred.owns(&before).is_err() => {
                        cred.check(&before.attr(*ino), WRITE)?;
                        Ok(context.now)
                    }
                    Some(set) => {
                        cred.owns(&before)?;
                        Ok(match set {
                            SetTime::Now => context.now,
                            SetTime::At(value) => value,
                        })
                    }
                };
                inode.atime = time(set.atime, inode.atime)?;
                inode.mtime = time(set.mtime, inode.mtime)?;
                inode.ctime = context.now;
                inode.version += 1;
                put_inode(txn, *ino, &inode);
                Ok(Out::Node(inode.attr(*ino), false))
            }
            Op::Write {
                ino,
                at,
                data,
                len,
                receipt,
                clear_ids,
            } => {
                if let Some((key, intent)) = receipt {
                    if let Some(value) = txn.get(&receipt_key(key)) {
                        let receipt: Receipt = decode(value)?;
                        if receipt.intent != intent {
                            return fail(libc::EEXIST);
                        }
                        return Ok(Out::Wrote {
                            start: receipt.start,
                            count: receipt.count,
                        });
                    }
                }
                let mut inode = read_inode(txn, *ino)?;
                match inode.kind {
                    Kind::File => {}
                    Kind::Dir => return fail(libc::EISDIR),
                    _ => return fail(libc::EINVAL),
                }
                let start = at.unwrap_or(inode.size);
                let end = start
                    .checked_add(*len)
                    .filter(|end| *end <= i64::MAX as u64)
                    .ok_or(Errno(libc::EFBIG))?;
                let size = inode.size.max(end);
                charge(txn, context, inode.size, size)?;
                if start < inode.size {
                    punch(txn, *ino, start, end)?;
                }
                match data {
                    Payload::Inline(data, sum) => {
                        let base = context.inline_base + context.inline_len;
                        context.inline_len += data.len() as u64;
                        context.inline.push(data.clone());
                        let extent = Extent::whole(
                            Object::Epoch(context.epoch),
                            base,
                            data.len() as u32,
                            vec![*sum],
                        );
                        let before = txn.last(&extent_key(*ino, 0), &extent_key(*ino, start));
                        let mut joined = None;
                        if let Some((key, value)) = before {
                            let mut left = Extent::decode(&value)?;
                            if key_tail(&key) + u64::from(left.len) == start && left.join(&extent) {
                                joined = Some((key, left));
                            }
                        }
                        match joined {
                            Some((key, left)) => txn.put(key, left.encode()),
                            None => txn.put(extent_key(*ino, start), extent.encode()),
                        }
                    }
                    Payload::Stored(extents) => {
                        let mut offset = start;
                        for extent in extents {
                            txn.put(extent_key(*ino, offset), extent.encode());
                            offset += u64::from(extent.len);
                        }
                    }
                }
                inode.size = size;
                if *clear_ids {
                    drop_ids(&mut inode);
                }
                touch(&mut inode, context.now);
                put_inode(txn, *ino, &inode);
                if let Some((key, intent)) = receipt {
                    let receipt = Receipt {
                        intent: intent.to_vec(),
                        start,
                        count: *len,
                        time: context.now,
                    };
                    txn.put(receipt_key(key), encode(&receipt));
                }
                Ok(Out::Wrote { start, count: *len })
            }
            Op::Allocate {
                ino,
                start,
                end,
                clear,
                grow,
                clear_ids,
            } => {
                let mut inode = read_inode(txn, *ino)?;
                if inode.kind != Kind::File {
                    return fail(libc::ENODEV);
                }
                if *clear && *start < inode.size {
                    punch(txn, *ino, *start, *end)?;
                }
                if *grow && *end > inode.size {
                    if *end > i64::MAX as u64 {
                        return fail(libc::EFBIG);
                    }
                    // This asks for room, so a limit of the volume means there is none.
                    resize(txn, context, *ino, &mut inode, *end).map_err(|error| match error {
                        Errno(libc::EDQUOT | libc::EFBIG) => Errno(libc::ENOSPC),
                        other => other,
                    })?;
                }
                if let Some(gid) = *clear_ids {
                    drop_ids(&mut inode);
                    if gid != inode.gid {
                        inode.mode &= !0o2000;
                    }
                }
                touch(&mut inode, context.now);
                put_inode(txn, *ino, &inode);
                Ok(Out::Done)
            }
            Op::Repack { ino, old, new } => {
                for (start, extent) in old {
                    let current = txn.get(&extent_key(*ino, *start));
                    if current.is_none_or(|value| **value != *extent.encode()) {
                        return fail(libc::EAGAIN);
                    }
                }
                for (start, _) in old {
                    txn.remove(&extent_key(*ino, *start));
                }
                for (start, extent) in new {
                    txn.put(extent_key(*ino, *start), extent.encode());
                }
                Ok(Out::Done)
            }
            Op::Lock { ino, lock } => {
                read_inode(txn, *ino)?;
                let held = read_locks(txn, *ino)?;
                if let Some(conflict) = conflict(&held, context.session, lock) {
                    return Ok(Out::Conflict(conflict));
                }
                let updated = relock(held.clone(), context.session, lock);
                if updated.is_empty() {
                    txn.remove(&locks_key(*ino));
                } else if updated != held {
                    txn.put(locks_key(*ino), encode(&updated));
                }
                Ok(Out::Done)
            }
            Op::Renew => {
                let key = session_key(context.session);
                let renewals = match txn.get(&key) {
                    Some(value) => decode::<Session>(value)?.renewals + 1,
                    None => 0,
                };
                let (low, high) = orphans();
                let mut wanted: Vec<_> = txn
                    .range(&low, &high)
                    .map(|(key, _)| key_id(key))
                    .filter(|ino| (context.open)(*ino))
                    .collect();
                let (low, high) = all_pins();
                let pinned: Vec<_> = txn
                    .range(&low, &high)
                    .filter(|(key, _)| key_tail(key) == context.session)
                    .map(|(key, _)| key_id(key))
                    .collect();
                for ino in pinned {
                    match wanted.iter().position(|wanted| *wanted == ino) {
                        Some(index) => drop(wanted.swap_remove(index)),
                        None => txn.remove(&pin_key(ino, context.session)),
                    }
                }
                for ino in wanted {
                    txn.put(pin_key(ino, context.session), []);
                }
                let session = Session {
                    renewals,
                    seen: context.revision,
                };
                txn.put(key, encode(&session));
                Ok(Out::Done)
            }
            Op::Fence { session, seen } => {
                let current = txn.get(&session_key(*session));
                if current.is_none_or(|value| *value != encode(seen)) {
                    return Ok(Out::Done);
                }
                end_session(txn, *session)
            }
            Op::Grant => {
                let key = grant_key(context.session);
                let held = match txn.get(&key) {
                    Some(value) => !decode::<Grant>(value)?.revoked,
                    None => false,
                };
                // The session may have ended while this was queued.
                let joined = txn.get(&session_key(context.session)).is_some();
                let terms = context.grant.filter(|_| joined && !held);
                if let Some(Terms { term, lent }) = terms {
                    let grant = Grant {
                        id: context.revision,
                        term,
                        lent,
                        revoked: false,
                    };
                    txn.put(key, encode(&grant));
                }
                Ok(Out::Done)
            }
            Op::Yield { always } => {
                let key = grant_key(context.session);
                if let Some(value) = txn.get(&key) {
                    if *always || decode::<Grant>(value)?.revoked {
                        txn.remove(&key);
                    }
                }
                Ok(Out::Done)
            }
            Op::Leave => {
                // The gateway stopped using its grant before it asked for this.
                txn.remove(&grant_key(context.session));
                end_session(txn, context.session)
            }
            Op::Reap => reap(txn, context),
            Op::ExpireReceipts { before } => {
                let (low, high) = receipts();
                let expired: Vec<_> = txn
                    .range(&low, &high)
                    .filter(|(_, value)| {
                        decode::<Receipt>(value).is_ok_and(|receipt| receipt.time < *before)
                    })
                    .map(|(key, _)| key.clone())
                    .take(2048)
                    .collect();
                for key in expired {
                    txn.remove(&key);
                }
                Ok(Out::Done)
            }
        }
    }
}

fn rename(
    txn: &mut Txn,
    context: &mut Context,
    cred: &Cred,
    (from, name): &(u64, Vec<u8>),
    (to, new_name): &(u64, Vec<u8>),
    noreplace: bool,
) -> Res<Out> {
    valid_name(name)?;
    valid_name(new_name)?;
    let mut source = read_dir(txn, *from)?;
    let mut target = read_dir(txn, *to)?;
    cred.check(&source.attr(*from), EXEC)?;
    cred.check(&target.attr(*to), EXEC)?;
    let (ino, kind) = child(txn, *from, name)?.ok_or(Errno(libc::ENOENT))?;
    let existing = child(txn, *to, new_name)?;
    if noreplace && existing.is_some() {
        return fail(libc::EEXIST);
    }
    if existing.is_some_and(|(other, _)| other == ino) {
        return Ok(Out::Done);
    }
    let mut inode = read_inode(txn, ino)?;
    removable(cred, &source, *from, &inode)?;
    cred.check(&target.attr(*to), WRITE)?;
    if kind == Kind::Dir && from != to {
        // Moving a directory rewrites its parent entry.
        cred.check(&inode.attr(ino), WRITE)?;
        let mut ancestor = *to;
        while ancestor != ROOT {
            if ancestor == ino {
                return fail(libc::EINVAL);
            }
            ancestor = read_dir(txn, ancestor)?.parent;
        }
    }
    let mut lost_dir = false;
    if let Some((victim, victim_kind)) = existing {
        let mut old = read_inode(txn, victim)?;
        removable(cred, &target, *to, &old)?;
        match (kind == Kind::Dir, victim_kind == Kind::Dir) {
            (true, false) => return fail(libc::ENOTDIR),
            (false, true) => return fail(libc::EISDIR),
            (true, true) => {
                if !is_empty(txn, victim) {
                    return fail(libc::ENOTEMPTY);
                }
                drop_link(txn, context, victim, &mut old);
                lost_dir = true;
            }
            (false, false) => drop_link(txn, context, victim, &mut old),
        }
    }
    txn.remove(&dentry_key(*from, name));
    txn.put(dentry_key(*to, new_name), encode_dentry(ino, kind));
    inode.ctime = context.now;
    inode.version += 1;
    if kind == Kind::Dir {
        inode.parent = *to;
        source.nlink -= 1;
        if from == to {
            source.nlink += u32::from(!lost_dir);
        } else {
            target.nlink += u32::from(!lost_dir);
        }
    }
    put_inode(txn, ino, &inode);
    touch(&mut source, context.now);
    put_inode(txn, *from, &source);
    if from != to {
        touch(&mut target, context.now);
        put_inode(txn, *to, &target);
    }
    Ok(Out::Done)
}

/// Free unlinked inodes that no session can still have open.
fn reap(txn: &mut Txn, context: &mut Context) -> Res<Out> {
    let (low, high) = sessions();
    let mut seen = u64::MAX;
    for (key, value) in txn.range(&low, &high) {
        if key_id(key) != context.session {
            seen = seen.min(decode::<Session>(value)?.seen);
        }
    }
    let (low, high) = orphans();
    let mut ready = Vec::new();
    for (key, value) in txn.range(&low, &high) {
        let ino = key_id(key);
        // Each session pins its open orphans when it renews. One that has not
        // renewed since the unlink might still need the file.
        if decode::<u64>(value)? >= seen || (context.open)(ino) {
            continue;
        }
        let (low, high) = pins(ino);
        let pinned = txn
            .range(&low, &high)
            .any(|(key, _)| key_tail(key) != context.session);
        if !pinned {
            ready.push(ino);
        }
        if ready.len() == 512 {
            break;
        }
    }
    if ready.is_empty() {
        return Ok(Out::Done);
    }
    let mut total = control(txn)?;
    for ino in ready {
        let inode = read_inode(txn, ino)?;
        total.inodes -= 1;
        total.bytes -= inode.size;
        let (low, high) = extents(ino);
        txn.remove_range(&low, &high);
        txn.remove(&inode_key(ino));
        txn.remove(&orphan_key(ino));
        txn.remove(&locks_key(ino));
        txn.remove(&pin_key(ino, context.session));
    }
    txn.put(control_key(), encode(&total));
    Ok(Out::Done)
}

fn end_session(txn: &mut Txn, session: u64) -> Res<Out> {
    txn.remove(&session_key(session));
    let (low, high) = all_pins();
    let pins: Vec<_> = txn
        .range(&low, &high)
        .filter(|(key, _)| key_tail(key) == session)
        .map(|(key, _)| key.clone())
        .collect();
    for key in pins {
        txn.remove(&key);
    }
    let (low, high) = all_locks();
    let mut changed = Vec::new();
    for (key, value) in txn.range(&low, &high) {
        let mut held: Vec<Held> = decode(value)?;
        let before = held.len();
        held.retain(|held| held.session != session);
        if held.len() != before {
            changed.push((key.clone(), held));
        }
    }
    for (key, held) in changed {
        if held.is_empty() {
            txn.remove(&key);
        } else {
            txn.put(key, encode(&held));
        }
    }
    Ok(Out::Done)
}

pub fn read_locks(txn: &Txn, ino: u64) -> Res<Vec<Held>> {
    match txn.get(&locks_key(ino)) {
        Some(value) => Ok(decode(value)?),
        None => Ok(vec![]),
    }
}

pub fn conflict(held: &[Held], session: u64, lock: &Lock) -> Option<Lock> {
    if lock.kind == LockKind::Unlock {
        return None;
    }
    held.iter()
        .find(|other| {
            other.lock.class == lock.class
                && (other.session, other.lock.owner) != (session, lock.owner)
                && other.lock.start < lock.end
                && lock.start < other.lock.end
                && (other.lock.kind == LockKind::Exclusive || lock.kind == LockKind::Exclusive)
        })
        .map(|held| held.lock)
}

/// Replace the owner's locks over the requested interval.
fn relock(held: Vec<Held>, session: u64, lock: &Lock) -> Vec<Held> {
    let mut merged = *lock;
    let mut result = Vec::with_capacity(held.len() + 1);
    for held in held {
        let other = held.lock;
        let own = held.session == session && other.owner == lock.owner && other.class == lock.class;
        if !own || other.end < lock.start || lock.end < other.start {
            result.push(held);
        } else if other.kind == lock.kind {
            merged.start = merged.start.min(other.start);
            merged.end = merged.end.max(other.end);
        } else {
            for (start, end) in [
                (other.start, other.end.min(lock.start)),
                (other.start.max(lock.end), other.end),
            ] {
                if start < end {
                    let lock = Lock {
                        start,
                        end,
                        ..other
                    };
                    result.push(Held { session, lock });
                }
            }
        }
    }
    if lock.kind != LockKind::Unlock {
        result.push(Held {
            session,
            lock: merged,
        });
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use s3afs::protocol::LockClass;

    fn lock(owner: u64, kind: LockKind, start: u64, end: u64) -> Lock {
        Lock {
            class: LockClass::Posix,
            kind,
            owner,
            start,
            end,
            pid: 1,
        }
    }

    #[test]
    fn record_locks_split_merge_and_conflict_by_owner() {
        use LockKind::*;
        let mut held = relock(vec![], 1, &lock(1, Exclusive, 0, 100));
        held = relock(held, 1, &lock(1, Unlock, 40, 60));
        let spans = |held: &[Held]| {
            let mut spans: Vec<_> = held.iter().map(|h| (h.lock.start, h.lock.end)).collect();
            spans.sort();
            spans
        };
        assert_eq!(spans(&held), [(0, 40), (60, 100)]);
        assert!(conflict(&held, 1, &lock(2, Shared, 39, 41)).is_some());
        assert!(conflict(&held, 1, &lock(2, Exclusive, 40, 60)).is_none());
        assert!(
            conflict(&held, 2, &lock(1, Shared, 0, 1)).is_some(),
            "sessions differ"
        );
        assert!(conflict(&held, 1, &lock(1, Shared, 0, 1)).is_none());
        held = relock(held, 1, &lock(1, Exclusive, 40, 60));
        assert_eq!(spans(&held), [(0, 100)]);
        held = relock(held, 1, &lock(1, Shared, 10, 20));
        assert_eq!(spans(&held), [(0, 10), (10, 20), (20, 100)]);
        assert!(conflict(&held, 1, &lock(2, Shared, 10, 20)).is_none());
    }
}
