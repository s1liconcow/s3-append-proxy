//! Catalog records and their keys.

use crate::catalog::Blob;
use anyhow::{bail, ensure, Result};
use minicbor::{Decode, Decoder, Encode, Encoder};
use s3afs::protocol::{Attr, Kind, Lock};

pub const ROOT: u64 = 1;
/// Checksums cover units of this size, counted from the start of a stored piece.
pub const UNIT: u32 = 64 * 1024;
pub const MAX_NAME: usize = 255;
pub const BLOCK: u32 = s3afs::BLOCK_SIZE;
pub const MAX_PATH: usize = 4095;

const INODE: u8 = 1;
const DENTRY: u8 = 2;
const EXTENT: u8 = 3;
const SESSION: u8 = 4;
const PIN: u8 = 5;
const RECEIPT: u8 = 6;
const LOCKS: u8 = 7;
const CONTROL: u8 = 8;
const ORPHAN: u8 = 9;
const GRANT: u8 = 10;

fn compose(table: u8, id: u64, rest: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(9 + rest.len());
    key.push(table);
    key.extend_from_slice(&id.to_be_bytes());
    key.extend_from_slice(rest);
    key
}

/// The bounds of every row whose key starts with this table and ID.
fn within(table: u8, id: u64) -> (Vec<u8>, Vec<u8>) {
    let high = match id.checked_add(1) {
        Some(next) => compose(table, next, &[]),
        None => vec![table + 1],
    };
    (compose(table, id, &[]), high)
}

pub fn inode_key(ino: u64) -> Vec<u8> {
    compose(INODE, ino, &[])
}

pub fn dentry_key(parent: u64, name: &[u8]) -> Vec<u8> {
    compose(DENTRY, parent, name)
}

pub fn dentries(parent: u64) -> (Vec<u8>, Vec<u8>) {
    within(DENTRY, parent)
}

pub fn extent_key(ino: u64, start: u64) -> Vec<u8> {
    compose(EXTENT, ino, &start.to_be_bytes())
}

pub fn extents(ino: u64) -> (Vec<u8>, Vec<u8>) {
    within(EXTENT, ino)
}

pub fn session_key(session: u64) -> Vec<u8> {
    compose(SESSION, session, &[])
}

pub fn sessions() -> (Vec<u8>, Vec<u8>) {
    (vec![SESSION], vec![SESSION + 1])
}

pub fn pin_key(ino: u64, session: u64) -> Vec<u8> {
    compose(PIN, ino, &session.to_be_bytes())
}

pub fn pins(ino: u64) -> (Vec<u8>, Vec<u8>) {
    within(PIN, ino)
}

pub fn all_pins() -> (Vec<u8>, Vec<u8>) {
    (vec![PIN], vec![PIN + 1])
}

pub fn receipt_key(digest: &[u8; 32]) -> Vec<u8> {
    [&[RECEIPT], digest.as_slice()].concat()
}

pub fn receipts() -> (Vec<u8>, Vec<u8>) {
    (vec![RECEIPT], vec![RECEIPT + 1])
}

pub fn locks_key(ino: u64) -> Vec<u8> {
    compose(LOCKS, ino, &[])
}

pub fn all_locks() -> (Vec<u8>, Vec<u8>) {
    (vec![LOCKS], vec![LOCKS + 1])
}

pub fn control_key() -> Vec<u8> {
    vec![CONTROL]
}

pub fn orphan_key(ino: u64) -> Vec<u8> {
    compose(ORPHAN, ino, &[])
}

pub fn orphans() -> (Vec<u8>, Vec<u8>) {
    (vec![ORPHAN], vec![ORPHAN + 1])
}

pub fn grant_key(session: u64) -> Vec<u8> {
    compose(GRANT, session, &[])
}

pub fn grants() -> (Vec<u8>, Vec<u8>) {
    (vec![GRANT], vec![GRANT + 1])
}

/// Whether setting this row changes nothing that a client can observe. The end
/// of a session is observable, since it invalidates open files.
pub fn invisible(key: &[u8], row: &Option<Blob>) -> bool {
    match key.first() {
        Some(&(GRANT | PIN)) => true,
        Some(&SESSION) => row.is_some(),
        _ => false,
    }
}

pub fn is_inode(key: &[u8]) -> bool {
    key.first() == Some(&INODE)
}

/// Whether this row marks a file without names.
pub fn is_orphan(key: &[u8]) -> bool {
    key.first() == Some(&ORPHAN)
}

/// Whether this row revokes a read grant.
pub fn revokes(key: &[u8], row: &Option<Blob>) -> bool {
    let revoked = |row: &Blob| decode::<Grant>(row).is_ok_and(|grant| grant.revoked);
    key.first() == Some(&GRANT) && row.as_ref().is_some_and(revoked)
}

/// The numeric component following the table byte.
pub fn key_id(key: &[u8]) -> u64 {
    key.get(1..9)
        .map_or(0, |id| u64::from_be_bytes(id.try_into().unwrap()))
}

/// The second numeric component of an extent or pin key.
pub fn key_tail(key: &[u8]) -> u64 {
    key.get(9..17)
        .map_or(0, |id| u64::from_be_bytes(id.try_into().unwrap()))
}

pub fn dentry_name(key: &[u8]) -> &[u8] {
    &key[9..]
}

pub fn encode<T: Encode<()>>(value: &T) -> Blob {
    minicbor::to_vec(value)
        .expect("encoding into memory")
        .into()
}

pub fn decode<'a, T: Decode<'a, ()>>(value: &'a [u8]) -> Result<T> {
    Ok(minicbor::decode(value)?)
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Inode {
    #[n(0)]
    pub kind: Kind,
    #[n(1)]
    pub mode: u32,
    #[n(2)]
    pub uid: u32,
    #[n(3)]
    pub gid: u32,
    #[n(4)]
    pub nlink: u32,
    #[n(5)]
    pub size: u64,
    #[n(6)]
    pub atime: i64,
    #[n(7)]
    pub mtime: i64,
    #[n(8)]
    pub ctime: i64,
    #[n(9)]
    pub version: u64,
    /// The containing directory. Zero for anything but a directory.
    #[n(10)]
    pub parent: u64,
    #[cbor(n(11), with = "minicbor::bytes")]
    pub symlink: Vec<u8>,
    /// Only devices have one, so other rows look as they did without it.
    #[n(12)]
    pub rdev: Option<u32>,
}

impl Inode {
    pub fn attr(&self, ino: u64) -> Attr {
        Attr {
            ino,
            kind: self.kind,
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            nlink: self.nlink,
            size: match self.kind {
                Kind::Symlink => self.symlink.len() as u64,
                _ => self.size,
            },
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            version: self.version,
            rdev: self.rdev.unwrap_or(0),
        }
    }
}

pub fn encode_dentry(ino: u64, kind: Kind) -> Blob {
    let mut value = [0; 9];
    value[0] = kind.dirent();
    value[1..].copy_from_slice(&ino.to_be_bytes());
    value.as_slice().into()
}

pub fn decode_dentry(value: &[u8]) -> Result<(u64, Kind)> {
    ensure!(value.len() == 9, "invalid directory entry");
    let kind = match value[0] {
        libc::DT_REG => Kind::File,
        libc::DT_DIR => Kind::Dir,
        libc::DT_LNK => Kind::Symlink,
        libc::DT_FIFO => Kind::Fifo,
        libc::DT_SOCK => Kind::Socket,
        libc::DT_CHR => Kind::Char,
        libc::DT_BLK => Kind::Block,
        _ => bail!("invalid directory entry type"),
    };
    Ok((u64::from_be_bytes(value[1..].try_into().unwrap()), kind))
}

/// The append object holding stored bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Object {
    Pack(u128),
    /// Small writes stay in the journal frame that published them.
    Epoch(u64),
}

/// A checksummed run of stored bytes, of which an extent may use a slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub object: Object,
    pub base: u64,
    pub size: u32,
    /// Bytes of the piece that precede the extent.
    pub skip: u32,
    /// CRC-32C of each `UNIT` of the piece.
    pub sums: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    pub len: u32,
    pub piece: Piece,
}

pub fn checksums(data: &[u8]) -> Vec<u32> {
    data.chunks(UNIT as usize).map(crc32c::crc32c).collect()
}

impl Extent {
    pub fn whole(object: Object, base: u64, size: u32, sums: Vec<u32>) -> Self {
        Self {
            len: size,
            piece: Piece {
                object,
                base,
                size,
                skip: 0,
                sums,
            },
        }
    }

    /// The part of this extent in `from..to`, keeping only the units it needs.
    pub fn slice(&self, from: u32, to: u32) -> Self {
        debug_assert!(from < to && to <= self.len);
        let piece = &self.piece;
        let start = piece.skip + from;
        let first = start / UNIT;
        let end = (piece.skip + to).div_ceil(UNIT);
        Self {
            len: to - from,
            piece: Piece {
                object: piece.object,
                base: piece.base + u64::from(first * UNIT),
                size: piece.size.min(end * UNIT) - first * UNIT,
                skip: start - first * UNIT,
                sums: piece.sums[first as usize..end as usize].to_vec(),
            },
        }
    }

    /// Absorb an extent stored directly after this one, if a single checksum
    /// unit can still describe the boundary.
    pub fn join(&mut self, next: &Extent) -> bool {
        let piece = &mut self.piece;
        let tail = piece.size % UNIT;
        if piece.object != next.piece.object
            || piece.base + u64::from(piece.size) != next.piece.base
            || piece.skip + self.len != piece.size
            || next.piece.skip != 0
            || next.piece.size != next.len
            || tail + next.len > UNIT
        {
            return false;
        }
        let sum = next.piece.sums[0];
        if tail == 0 {
            piece.sums.push(sum);
        } else {
            let last = piece.sums.last_mut().expect("nonempty piece");
            *last = crc32c::crc32c_combine(*last, sum, next.len as usize);
        }
        piece.size += next.len;
        self.len += next.len;
        true
    }

    pub fn encode(&self) -> Blob {
        let mut out = Encoder::new(Vec::with_capacity(40 + self.piece.sums.len() * 4));
        let sums: Vec<u8> = self
            .piece
            .sums
            .iter()
            .flat_map(|s| s.to_be_bytes())
            .collect();
        let encoded = (|| {
            out.array(6)?.u32(self.len)?;
            match self.piece.object {
                Object::Pack(id) => out.bytes(&id.to_be_bytes())?,
                Object::Epoch(epoch) => out.u64(epoch)?,
            };
            out.u64(self.piece.base)?
                .u32(self.piece.size)?
                .u32(self.piece.skip)?
                .bytes(&sums)?;
            Ok::<_, minicbor::encode::Error<std::convert::Infallible>>(())
        })();
        encoded.expect("encoding into memory");
        out.into_writer().into()
    }

    pub fn decode(value: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(value);
        ensure!(input.array()? == Some(6), "invalid extent");
        let len = input.u32()?;
        let object = match input.datatype()? {
            minicbor::data::Type::Bytes => {
                Object::Pack(u128::from_be_bytes(input.bytes()?.try_into()?))
            }
            _ => Object::Epoch(input.u64()?),
        };
        let (base, size, skip) = (input.u64()?, input.u32()?, input.u32()?);
        let sums: Vec<_> = input
            .bytes()?
            .chunks(4)
            .map(|sum| Ok(u32::from_be_bytes(sum.try_into()?)))
            .collect::<Result<_>>()?;
        ensure!(
            len > 0
                && skip.checked_add(len).is_some_and(|end| end <= size)
                && sums.len() == size.div_ceil(UNIT) as usize,
            "invalid extent bounds"
        );
        Ok(Self {
            len,
            piece: Piece {
                object,
                base,
                size,
                skip,
                sums,
            },
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Control {
    #[n(0)]
    pub next_ino: u64,
    #[n(1)]
    pub inodes: u64,
    #[n(2)]
    pub bytes: u64,
}

/// A gateway's lease. Any change to the record counts as a renewal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Session {
    #[n(0)]
    pub renewals: u64,
    /// The session has pinned its open files among orphans up to here.
    #[n(1)]
    pub seen: u64,
}

/// A gateway's permission to read its replica without a probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Grant {
    /// The revision at which it was recorded.
    #[n(0)]
    pub id: u64,
    /// Milliseconds for which one confirmation of the replica lasts.
    #[n(1)]
    pub term: u32,
    /// Milliseconds after which the kernel has nothing left that was lent to
    /// it under this grant. Zero if nothing is.
    #[n(2)]
    pub lent: u32,
    #[n(3)]
    pub revoked: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Receipt {
    #[cbor(n(0), with = "minicbor::bytes")]
    pub intent: Vec<u8>,
    #[n(1)]
    pub start: u64,
    #[n(2)]
    pub count: u64,
    #[n(3)]
    pub time: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Held {
    #[n(0)]
    pub session: u64,
    #[n(1)]
    pub lock: Lock,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extent_slices_and_joins_keep_valid_checksums() {
        let data: Vec<u8> = (0..300_000u32).map(|n| ((n * 7) >> 3) as u8).collect();
        let whole = Extent::whole(Object::Pack(9), 0, data.len() as u32, checksums(&data));
        for (from, to) in [
            (0, 1),
            (65_535, 65_537),
            (70_000, 299_999),
            (299_999, 300_000),
        ] {
            // Slicing twice must agree with slicing once.
            for part in [
                whole.slice(from, to),
                whole
                    .slice(from / 2, to)
                    .slice(from - from / 2, to - from / 2),
            ] {
                let piece = &part.piece;
                let stored = &data[piece.base as usize..][..piece.size as usize];
                assert_eq!(checksums(stored), piece.sums);
                assert_eq!(
                    stored[piece.skip as usize..][..part.len as usize],
                    data[from as usize..to as usize]
                );
                assert_eq!(Extent::decode(&part.encode()).unwrap(), part);
            }
        }
        let small = |start: usize, len: usize| {
            let bytes = &data[start..start + len];
            Extent::whole(Object::Epoch(3), start as u64, len as u32, checksums(bytes))
        };
        let mut joined = small(0, 60_000);
        assert!(!joined.join(&small(60_000, 6_000)), "a unit would overflow");
        assert!(joined.join(&small(60_000, 5_536)));
        assert!(joined.join(&small(65_536, 100)));
        assert!(!joined.join(&small(70_000, 1)), "not adjacent");
        assert_eq!(joined.piece.sums, checksums(&data[..65_636]));
    }

    #[test]
    fn damaged_extents_are_rejected() {
        let extent = Extent::whole(Object::Epoch(1), 5, 100, vec![1]);
        for damage in [
            |e: &mut Extent| e.len = 101,
            |e: &mut Extent| e.piece.sums.clear(),
            |e: &mut Extent| e.piece.skip = 1,
            |e: &mut Extent| e.len = 0,
        ] {
            let mut extent = extent.clone();
            damage(&mut extent);
            assert!(Extent::decode(&extent.encode()).is_err());
        }
    }
}
