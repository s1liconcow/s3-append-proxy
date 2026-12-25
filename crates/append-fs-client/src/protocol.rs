//! Messages exchanged with a filesystem gateway.
//!
//! A frame on a Unix socket is `head length (u32 LE) | data length (u32 LE) |
//! CBOR head | data`. `POST /fs/v1/rpc` carries one such frame per HTTP body.
//! File bytes always travel in the data section, outside the CBOR head.

use minicbor::{Decode, Encode};

pub const VERSION: u32 = 1;
/// The largest number of file bytes accepted or returned by one request.
pub const MAX_IO: usize = 8 * 1024 * 1024;
/// The largest encoded head. A directory page or path always fits.
pub const MAX_HEAD: usize = 1024 * 1024;

/// The `RESOLVE_` flags of Linux's `openat2`, which macOS lacks.
pub mod resolve {
    pub const NO_XDEV: u64 = 0x01;
    pub const NO_MAGICLINKS: u64 = 0x02;
    pub const NO_SYMLINKS: u64 = 0x04;
    pub const BENEATH: u64 = 0x08;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Encode, Decode)]
#[cbor(index_only)]
pub enum Kind {
    #[n(0)]
    File,
    #[n(1)]
    Dir,
    #[n(2)]
    Symlink,
    #[n(3)]
    Fifo,
    #[n(4)]
    Socket,
    #[n(5)]
    Char,
    #[n(6)]
    Block,
}

impl Kind {
    /// The `S_IFMT` bits of `st_mode`.
    #[allow(clippy::unnecessary_cast)]
    pub fn format(self) -> u32 {
        match self {
            Kind::File => libc::S_IFREG as u32,
            Kind::Dir => libc::S_IFDIR as u32,
            Kind::Symlink => libc::S_IFLNK as u32,
            Kind::Fifo => libc::S_IFIFO as u32,
            Kind::Socket => libc::S_IFSOCK as u32,
            Kind::Char => libc::S_IFCHR as u32,
            Kind::Block => libc::S_IFBLK as u32,
        }
    }

    /// The `d_type` value of a directory entry.
    pub fn dirent(self) -> u8 {
        match self {
            Kind::File => libc::DT_REG,
            Kind::Dir => libc::DT_DIR,
            Kind::Symlink => libc::DT_LNK,
            Kind::Fifo => libc::DT_FIFO,
            Kind::Socket => libc::DT_SOCK,
            Kind::Char => libc::DT_CHR,
            Kind::Block => libc::DT_BLK,
        }
    }

    /// Whether the kernel implements files of this kind, and the volume only
    /// keeps their names and attributes.
    pub fn special(self) -> bool {
        !matches!(self, Kind::File | Kind::Dir | Kind::Symlink)
    }
}

/// The 32-bit form in which Linux and volumes store a device number. `None`
/// if it does not fit.
pub fn device(major: u32, minor: u32) -> Option<u32> {
    let fits = major < 1 << 12 && minor < 1 << 20;
    fits.then_some(minor & 0xff | major << 8 | (minor & !0xff) << 12)
}

/// The major and minor number in the result of `device`.
pub fn device_parts(device: u32) -> (u32, u32) {
    (device >> 8 & 0xfff, device & 0xff | device >> 12 & !0xff)
}

/// Inode attributes. Times are nanoseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Attr {
    #[n(0)]
    pub ino: u64,
    #[n(1)]
    pub kind: Kind,
    /// Permission, set-ID and sticky bits, without the file type.
    #[n(2)]
    pub mode: u32,
    #[n(3)]
    pub uid: u32,
    #[n(4)]
    pub gid: u32,
    #[n(5)]
    pub nlink: u32,
    #[n(6)]
    pub size: u64,
    #[n(7)]
    pub atime: i64,
    #[n(8)]
    pub mtime: i64,
    #[n(9)]
    pub ctime: i64,
    /// Changes whenever the inode, its bytes or its entries change.
    #[n(10)]
    pub version: u64,
    /// The number of a character or block device, as `device` encodes it.
    #[cbor(n(11), default)]
    pub rdev: u32,
}

/// A path relative to an open directory, or to the volume root.
#[derive(Clone, Debug, Default, PartialEq, Eq, Encode, Decode)]
pub struct At {
    #[n(0)]
    pub dir: Option<u64>,
    #[cbor(n(1), with = "minicbor::bytes")]
    pub path: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub enum Target {
    #[n(0)]
    Handle(#[n(0)] u64),
    #[n(1)]
    Path(#[n(0)] At, #[n(1)] bool),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub enum SetTime {
    #[n(0)]
    Now,
    #[n(1)]
    At(#[n(0)] i64),
}

/// Attribute changes. Absent fields keep their current value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Encode, Decode)]
pub struct SetAttr {
    #[n(0)]
    pub mode: Option<u32>,
    #[n(1)]
    pub uid: Option<u32>,
    #[n(2)]
    pub gid: Option<u32>,
    #[n(3)]
    pub size: Option<u64>,
    #[n(4)]
    pub atime: Option<SetTime>,
    #[n(5)]
    pub mtime: Option<SetTime>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
#[cbor(index_only)]
pub enum LockClass {
    #[n(0)]
    Posix,
    #[n(1)]
    Flock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
#[cbor(index_only)]
pub enum LockKind {
    #[n(0)]
    Shared,
    #[n(1)]
    Exclusive,
    #[n(2)]
    Unlock,
}

/// An advisory lock request over the half-open byte interval `start..end`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Lock {
    #[n(0)]
    pub class: LockClass,
    #[n(1)]
    pub kind: LockKind,
    #[n(2)]
    pub owner: u64,
    #[n(3)]
    pub start: u64,
    #[n(4)]
    pub end: u64,
    #[n(5)]
    pub pid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Entry {
    #[n(0)]
    pub ino: u64,
    #[n(1)]
    pub kind: Kind,
    #[cbor(n(2), with = "minicbor::bytes")]
    pub name: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Encode, Decode)]
pub struct StatFs {
    /// Logical capacity in bytes.
    #[n(0)]
    pub capacity: u64,
    #[n(1)]
    pub used: u64,
    #[n(2)]
    pub max_inodes: u64,
    #[n(3)]
    pub inodes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub enum Request {
    /// First request on a socket. With `linux_paths`, a symlink that leaves the
    /// volume is answered by `Redirect` instead of restarting at its root.
    #[n(0)]
    Hello {
        #[n(0)]
        version: u32,
        #[n(1)]
        linux_paths: bool,
    },
    /// `flags` are Linux open flags and `mode` has the caller's umask applied.
    /// With `anchor` the reply carries a descriptor whose lifetime owns the handle.
    #[n(1)]
    Open {
        #[n(0)]
        at: At,
        #[n(1)]
        flags: i32,
        #[n(2)]
        mode: u32,
        #[n(3)]
        anchor: bool,
        /// `RESOLVE_` flags as for `openat2`.
        #[n(4)]
        resolve: u64,
    },
    /// Look up a handle inherited across `exec`.
    #[n(2)]
    Attach {
        #[n(0)]
        handle: u64,
    },
    #[n(3)]
    Close {
        #[n(0)]
        handle: u64,
    },
    /// Without an offset, use and advance the shared cursor.
    #[n(4)]
    Read {
        #[n(0)]
        handle: u64,
        #[n(1)]
        offset: Option<u64>,
        #[n(2)]
        len: u32,
    },
    /// Appending handles ignore the offset and write at end of file. A `key`
    /// makes a retried append return its original result.
    #[n(5)]
    Write {
        #[n(0)]
        handle: u64,
        #[n(1)]
        offset: Option<u64>,
        #[n(2)]
        append: bool,
        #[n(3)]
        key: Option<String>,
    },
    #[n(6)]
    Seek {
        #[n(0)]
        handle: u64,
        #[n(1)]
        offset: i64,
        #[n(2)]
        whence: i32,
    },
    /// Read, and optionally replace, the status flags of a description.
    #[n(7)]
    Flags {
        #[n(0)]
        handle: u64,
        #[n(1)]
        set: Option<i32>,
    },
    #[n(8)]
    Stat {
        #[n(0)]
        target: Target,
    },
    #[n(9)]
    SetAttr {
        #[n(0)]
        target: Target,
        #[n(1)]
        set: SetAttr,
    },
    #[n(10)]
    Access {
        #[n(0)]
        at: At,
        #[n(1)]
        mask: u32,
        #[n(2)]
        follow: bool,
    },
    #[n(11)]
    Mkdir {
        #[n(0)]
        at: At,
        #[n(1)]
        mode: u32,
    },
    #[n(12)]
    Unlink {
        #[n(0)]
        at: At,
        #[n(1)]
        dir: bool,
    },
    #[n(13)]
    Rename {
        #[n(0)]
        from: At,
        #[n(1)]
        to: At,
        #[n(2)]
        noreplace: bool,
    },
    #[n(14)]
    Link {
        #[n(0)]
        from: At,
        #[n(1)]
        to: At,
        #[n(2)]
        follow: bool,
    },
    #[n(15)]
    Symlink {
        #[cbor(n(0), with = "minicbor::bytes")]
        target: Vec<u8>,
        #[n(1)]
        at: At,
    },
    #[n(16)]
    ReadLink {
        #[n(0)]
        at: At,
    },
    /// Entries from the snapshot pinned when the directory was opened. The
    /// position counts entries, and zero takes a new snapshot.
    #[n(17)]
    ReadDir {
        #[n(0)]
        handle: u64,
        #[n(1)]
        position: u64,
    },
    #[n(18)]
    Sync {
        #[n(0)]
        handle: u64,
    },
    #[n(19)]
    StatFs,
    #[n(20)]
    Lock {
        #[n(0)]
        handle: u64,
        #[n(1)]
        lock: Lock,
        #[n(2)]
        wait: bool,
    },
    #[n(21)]
    GetLock {
        #[n(0)]
        handle: u64,
        #[n(1)]
        lock: Lock,
    },
    /// The current absolute path of an open directory within the volume.
    #[n(22)]
    DirPath {
        #[n(0)]
        handle: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub enum Response {
    /// A Linux errno.
    #[n(0)]
    Error(#[n(0)] i32),
    /// Continue resolution at this path outside the volume.
    #[n(1)]
    Redirect(#[cbor(n(0), with = "minicbor::bytes")] Vec<u8>),
    #[n(2)]
    Done,
    #[n(3)]
    Hello {
        #[n(0)]
        version: u32,
        #[n(1)]
        volume: String,
        #[n(2)]
        uuid: String,
    },
    #[n(4)]
    Opened {
        #[n(0)]
        handle: u64,
        #[n(1)]
        flags: i32,
        #[n(2)]
        attr: Attr,
    },
    /// File bytes follow in the data section.
    #[n(5)]
    Data,
    #[n(6)]
    Written {
        #[n(0)]
        start: u64,
        #[n(1)]
        count: u64,
    },
    #[n(7)]
    Offset(#[n(0)] u64),
    #[n(8)]
    Flags(#[n(0)] i32),
    #[n(9)]
    Attr(#[n(0)] Attr),
    #[n(10)]
    Path(#[cbor(n(0), with = "minicbor::bytes")] Vec<u8>),
    /// An empty page marks the end.
    #[n(11)]
    Entries(#[n(0)] Vec<Entry>),
    #[n(12)]
    StatFs(#[n(0)] StatFs),
    #[n(13)]
    Lock(#[n(0)] Option<Lock>),
}

/// Encode a complete frame, without its data section.
pub fn head<T: Encode<()>>(message: &T, data: usize) -> Vec<u8> {
    let mut frame = vec![0; 8];
    minicbor::encode(message, &mut frame).expect("encoding into memory");
    let length = (frame.len() - 8) as u32;
    frame[..4].copy_from_slice(&length.to_le_bytes());
    frame[4..8].copy_from_slice(&(data as u32).to_le_bytes());
    frame
}

/// Head and data lengths from the eight-byte prefix, if within bounds.
pub fn lengths(prefix: [u8; 8]) -> Option<(usize, usize)> {
    let head = u32::from_le_bytes(prefix[..4].try_into().unwrap()) as usize;
    let data = u32::from_le_bytes(prefix[4..].try_into().unwrap()) as usize;
    (head <= MAX_HEAD && data <= MAX_IO).then_some((head, data))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_keep_binary_paths_and_reject_oversized_lengths() {
        let request = Request::Open {
            at: At {
                dir: Some(7),
                path: b"a\xff/b".to_vec(),
            },
            flags: libc::O_RDWR | libc::O_CREAT,
            mode: 0o640,
            anchor: true,
            resolve: 0,
        };
        let frame = head(&request, 12);
        let (length, data) = lengths(frame[..8].try_into().unwrap()).unwrap();
        assert_eq!((length, data), (frame.len() - 8, 12));
        assert_eq!(minicbor::decode::<Request>(&frame[8..]).unwrap(), request);
        assert_eq!(lengths([0, 0, 0, 0, 1, 0, 0x80, 0]), None);
        assert_eq!(lengths([1, 0, 0x10, 0, 0, 0, 0, 0]), None);
    }
}
