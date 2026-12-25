//! Pairs of a macOS number and the one that Linux on x86-64 uses for the same.
//! They are spelled out so that tests on any host can check them.

/// Errors below 35 are the same on both, but for `EDEADLK`.
const ERRORS: [(i32, i32); 42] = [
    (11, 35),  // EDEADLK
    (35, 11),  // EAGAIN
    (36, 115), // EINPROGRESS
    (37, 114), // EALREADY
    (38, 88),  // ENOTSOCK
    (39, 89),  // EDESTADDRREQ
    (40, 90),  // EMSGSIZE
    (41, 91),  // EPROTOTYPE
    (42, 92),  // ENOPROTOOPT
    (43, 93),  // EPROTONOSUPPORT
    (45, 95),  // ENOTSUP, before EOPNOTSUPP so that it is the one received
    (102, 95), // EOPNOTSUPP
    (47, 97),  // EAFNOSUPPORT
    (48, 98),  // EADDRINUSE
    (49, 99),  // EADDRNOTAVAIL
    (50, 100), // ENETDOWN
    (51, 101), // ENETUNREACH
    (52, 102), // ENETRESET
    (53, 103), // ECONNABORTED
    (54, 104), // ECONNRESET
    (55, 105), // ENOBUFS
    (56, 106), // EISCONN
    (57, 107), // ENOTCONN
    (60, 110), // ETIMEDOUT
    (61, 111), // ECONNREFUSED
    (62, 40),  // ELOOP
    (63, 36),  // ENAMETOOLONG
    (64, 112), // EHOSTDOWN
    (65, 113), // EHOSTUNREACH
    (66, 39),  // ENOTEMPTY
    (68, 87),  // EUSERS
    (69, 122), // EDQUOT
    (70, 116), // ESTALE
    (77, 37),  // ENOLCK
    (78, 38),  // ENOSYS
    (84, 75),  // EOVERFLOW
    (89, 125), // ECANCELED
    (91, 42),  // ENOMSG
    (92, 84),  // EILSEQ
    (93, 61),  // ENOATTR
    (94, 74),  // EBADMSG
    (100, 71), // EPROTO
];

/// Open flags. The access mode is the same on both.
const FLAGS: [(i32, i32); 12] = [
    (0x4, 0o4000),             // O_NONBLOCK
    (0x8, 0o2000),             // O_APPEND
    (0x80, 0o4000000),         // O_SYNC, without the bit of O_DSYNC
    (0x40_0000, 0o10000),      // O_DSYNC
    (0x100, 0o400000),         // O_NOFOLLOW
    (0x200, 0o100),            // O_CREAT
    (0x400, 0o1000),           // O_TRUNC
    (0x800, 0o200),            // O_EXCL
    (0x2_0000, 0o400),         // O_NOCTTY
    (0x10_0000, 0o200000),     // O_DIRECTORY
    (0x100_0000, 0o2000000),   // O_CLOEXEC
    (0x4000_0000, 0o10000000), // O_EXEC for O_PATH
];

const IO_ERROR: i32 = 5;

fn errno(from: i32, found: Option<i32>) -> i32 {
    match (found, from) {
        (Some(to), _) => to,
        (None, 1..=34) => from,
        _ => IO_ERROR,
    }
}

pub fn errno_to_wire(code: i32) -> i32 {
    let pair = ERRORS.iter().find(|(mac, _)| *mac == code);
    errno(code, pair.map(|(_, linux)| *linux))
}

pub fn errno_from_wire(code: i32) -> i32 {
    let pair = ERRORS.iter().find(|(_, linux)| *linux == code);
    errno(code, pair.map(|(mac, _)| *mac))
}

/// Flags without a counterpart are dropped.
pub fn flags_to_wire(flags: i32) -> i32 {
    let known = FLAGS.iter().filter(|(mac, _)| flags & mac != 0);
    known.fold(flags & 3, |all, (_, linux)| all | linux)
}

pub fn flags_from_wire(flags: i32) -> i32 {
    let known = FLAGS.iter().filter(|(_, linux)| flags & linux != 0);
    known.fold(flags & 3, |all, (mac, _)| all | mac)
}

/// `SEEK_DATA` and `SEEK_HOLE` are swapped.
pub fn whence_to_wire(whence: i32) -> i32 {
    match whence {
        3 => 4,
        4 => 3,
        same => same,
    }
}

pub use whence_to_wire as whence_from_wire;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_survive_the_way_there_and_back() {
        for code in (1..=106).filter(|code| errno_to_wire(*code) != IO_ERROR && *code != 102) {
            assert_eq!(errno_from_wire(errno_to_wire(code)), code);
        }
        for (mac, _) in FLAGS {
            assert_eq!(flags_from_wire(flags_to_wire(mac | 2)), mac | 2);
        }
        assert_eq!(whence_from_wire(whence_to_wire(3)), 3);
        assert_eq!(errno_to_wire(44), IO_ERROR);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn numbers_are_those_of_this_system() {
        let pairs = [
            (libc::EDEADLK, 35),
            (libc::EAGAIN, 11),
            (libc::ENOTSUP, 95),
            (libc::EOPNOTSUPP, 95),
            (libc::ELOOP, 40),
            (libc::ENAMETOOLONG, 36),
            (libc::ENOTEMPTY, 39),
            (libc::EMSGSIZE, 90),
            (libc::EHOSTUNREACH, 113),
            (libc::EDQUOT, 122),
            (libc::ESTALE, 116),
            (libc::ENOLCK, 37),
            (libc::ENOSYS, 38),
            (libc::EOVERFLOW, 75),
            (libc::EPROTO, 71),
            (libc::EPROTONOSUPPORT, 93),
            (libc::ENOENT, 2),
            (libc::ENXIO, 6),
            (libc::ERANGE, 34),
        ];
        for (code, linux) in pairs {
            assert_eq!(errno_to_wire(code), linux, "errno {code}");
        }
        let all = libc::O_CREAT
            | libc::O_EXCL
            | libc::O_TRUNC
            | libc::O_APPEND
            | libc::O_NONBLOCK
            | libc::O_DIRECTORY
            | libc::O_NOFOLLOW
            | libc::O_CLOEXEC;
        assert_eq!(flags_to_wire(all), 0o2607300 | 0o4000);
        assert_eq!(flags_to_wire(libc::O_RDWR | libc::O_DSYNC), 0o10002);
        assert_eq!(whence_to_wire(libc::SEEK_DATA), 3);
    }
}
