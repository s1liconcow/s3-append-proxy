//! Blocking, thread-safe client for a gateway's Unix socket.
//!
//! Socket I/O goes through `sys`. The preload library links this module and
//! interposes `read`, `write` and `close`, so calling those could recurse.

use crate::{
    protocol::{head, lengths, Request, Response, VERSION},
    sys,
};
use std::{
    mem,
    os::fd::RawFd,
    ptr,
    sync::{
        atomic::{AtomicI32, Ordering},
        Mutex, MutexGuard, PoisonError,
    },
};

/// An errno of this system.
pub type Errno = i32;

const IDLE: usize = 16;
fn result(count: isize) -> Result<usize, Errno> {
    usize::try_from(count).map_err(|_| sys::last_error())
}

/// Close a descriptor without passing through an interposed `close`.
pub fn close(fd: RawFd) {
    unsafe { sys::close(fd) };
}

struct Conn(RawFd);

impl Drop for Conn {
    fn drop(&mut self) {
        close(self.0);
    }
}

impl Conn {
    fn open(path: &[u8]) -> Result<Self, Errno> {
        let mut address: libc::sockaddr_un = unsafe { mem::zeroed() };
        address.sun_family = libc::AF_UNIX as _;
        if path.len() >= address.sun_path.len() {
            return Err(libc::ENAMETOOLONG);
        }
        for (slot, byte) in address.sun_path.iter_mut().zip(path) {
            *slot = *byte as _;
        }
        unsafe {
            let fd = sys::stream_socket();
            if fd < 0 {
                return Err(sys::last_error());
            }
            let mut conn = Conn(fd);
            let length = mem::size_of::<libc::sockaddr_un>() as u32;
            if libc::connect(fd, ptr::from_ref(&address).cast(), length) < 0 {
                return Err(libc::EHOSTUNREACH);
            }
            let high = sys::fcntl(fd, libc::F_DUPFD_CLOEXEC, sys::floor() as usize);
            if high >= 0 {
                conn = Conn(high);
            }
            Ok(conn)
        }
    }

    fn write(&self, mut head: &[u8], mut data: &[u8]) -> Result<(), Errno> {
        while !head.is_empty() || !data.is_empty() {
            let parts = [head, data].map(|part| libc::iovec {
                iov_base: part.as_ptr() as *mut _,
                iov_len: part.len(),
            });
            let mut message: libc::msghdr = unsafe { mem::zeroed() };
            message.msg_iov = parts.as_ptr() as *mut _;
            message.msg_iovlen = 2;
            match result(unsafe { sys::sendmsg(self.0, &message) }) {
                Ok(count) => {
                    let first = count.min(head.len());
                    head = &head[first..];
                    data = &data[count - first..];
                }
                Err(libc::EINTR) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn read(&self, mut into: &mut [u8]) -> Result<(), Errno> {
        while !into.is_empty() {
            let count = unsafe { sys::read(self.0, into.as_mut_ptr().cast(), into.len()) };
            match result(count) {
                Ok(0) => return Err(libc::EPIPE),
                Ok(count) => into = &mut into[count..],
                Err(libc::EINTR) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Read the frame prefix, accepting one passed descriptor.
    fn prefix(&self) -> Result<([u8; 8], Option<RawFd>), Errno> {
        let mut prefix = [0; 8];
        let mut control = [0u64; 8];
        let mut part = libc::iovec {
            iov_base: prefix.as_mut_ptr().cast(),
            iov_len: 8,
        };
        let mut message: libc::msghdr = unsafe { mem::zeroed() };
        message.msg_iov = &mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = mem::size_of_val(&control) as _;
        let count = loop {
            match result(unsafe { sys::recvmsg(self.0, &mut message) }) {
                Ok(0) => return Err(libc::EPIPE),
                Ok(count) => break count,
                Err(libc::EINTR) => {}
                Err(error) => return Err(error),
            }
        };
        let fd = unsafe { sys::passed(&message) };
        if let Err(error) = self.read(&mut prefix[count..]) {
            if let Some(fd) = fd {
                close(fd);
            }
            return Err(error);
        }
        Ok((prefix, fd))
    }
}

/// The reply to one request.
pub struct Reply {
    pub response: Response,
    /// Bytes stored in the caller's buffer.
    pub data: usize,
    /// The anchor returned by an `Open` that asked for one.
    pub fd: Option<RawFd>,
}

/// Keeps the connection pool locked.
pub struct Forking<'a> {
    _idle: MutexGuard<'a, Vec<Conn>>,
}

pub struct Client {
    path: Vec<u8>,
    linux_paths: bool,
    idle: Mutex<Vec<Conn>>,
    pid: AtomicI32,
}

impl Client {
    pub fn new(path: impl Into<Vec<u8>>, linux_paths: bool) -> Self {
        Self {
            path: path.into(),
            linux_paths,
            idle: Mutex::new(Vec::new()),
            pid: AtomicI32::new(unsafe { libc::getpid() }),
        }
    }

    /// Whether this descriptor is one of the client's idle connections.
    pub fn owns(&self, fd: RawFd) -> bool {
        fd >= sys::floor() && self.lock().iter().any(|conn| conn.0 == fd)
    }

    /// Close idle connections, before the caller reuses or closes a range of
    /// descriptor numbers that may include them.
    pub fn disconnect(&self) {
        self.lock().clear();
    }

    /// Block other threads from using the pool while the process forks. Both
    /// processes then drop the guard.
    pub fn lock_for_fork(&self) -> Forking<'_> {
        Forking { _idle: self.lock() }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Conn>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn connect(&self) -> Result<Conn, Errno> {
        let conn = Conn::open(&self.path)?;
        let hello = Request::Hello {
            version: VERSION,
            linux_paths: self.linux_paths,
        };
        match exchange(&conn, &hello, &[], &mut [])?.response {
            Response::Hello { version, .. } if version == VERSION => Ok(conn),
            _ => Err(libc::EPROTONOSUPPORT),
        }
    }

    fn checkout(&self) -> Result<(Conn, bool), Errno> {
        let pid = unsafe { libc::getpid() };
        let mut idle = self.lock();
        if self.pid.swap(pid, Ordering::Relaxed) != pid {
            // A forked child must not share its parent's request streams.
            idle.clear();
        }
        let reused = idle.pop();
        drop(idle);
        match reused {
            Some(conn) => Ok((conn, true)),
            None => Ok((self.connect()?, false)),
        }
    }

    /// Send one request. `into` receives the returned file bytes.
    ///
    /// A broken connection is retried once when the request had not reached the
    /// gateway or cannot change anything. Any other failure after sending
    /// reports `EIO`, since the change may have committed.
    pub fn call(&self, request: &Request, data: &[u8], into: &mut [u8]) -> Result<Reply, Errno> {
        for _ in 0..=IDLE {
            let (conn, reused) = self.checkout()?;
            // A gateway restart leaves closed connections in the pool.
            if reused && stale(&conn) {
                continue;
            }
            match exchange(&conn, request, data, into) {
                Ok(reply) => {
                    let mut idle = self.lock();
                    if idle.len() < IDLE {
                        idle.push(conn);
                    }
                    return match reply.response {
                        Response::Error(code) => Err(code),
                        _ => Ok(reply),
                    };
                }
                Err(_) if reused && repeatable(request) => continue,
                Err(_) => return Err(libc::EIO),
            }
        }
        Err(libc::EHOSTUNREACH)
    }
}

fn stale(conn: &Conn) -> bool {
    let mut poll = libc::pollfd {
        fd: conn.0,
        events: libc::POLLIN,
        revents: 0,
    };
    // An idle connection has nothing to read, so any event means it closed.
    unsafe { sys::poll(&mut poll) != 0 }
}

fn repeatable(request: &Request) -> bool {
    match request {
        Request::Read { offset, .. } => offset.is_some(),
        Request::Write { append, key, .. } => *append && key.is_some(),
        Request::Stat { .. }
        | Request::Access { .. }
        | Request::ReadLink { .. }
        | Request::ReadDir { .. }
        | Request::Attach { .. }
        | Request::DirPath { .. }
        | Request::Sync { .. }
        | Request::GetLock { .. }
        | Request::StatFs => true,
        Request::Flags { set, .. } => set.is_none(),
        _ => false,
    }
}

fn exchange(conn: &Conn, request: &Request, data: &[u8], into: &mut [u8]) -> Result<Reply, Errno> {
    conn.write(&head(request.to_wire().as_ref(), data.len()), data)?;
    let (prefix, fd) = conn.prefix()?;
    let result = (|| {
        let (size, length) = lengths(prefix).ok_or(libc::EPROTO)?;
        let mut message = vec![0; size];
        conn.read(&mut message)?;
        let response: Response = minicbor::decode(&message).map_err(|_| libc::EPROTO)?;
        conn.read(into.get_mut(..length).ok_or(libc::EPROTO)?)?;
        Ok((response.from_wire(), length))
    })();
    match result {
        Ok((response, data)) => Ok(Reply { response, data, fd }),
        Err(error) => {
            if let Some(fd) = fd {
                close(fd);
            }
            Err(error)
        }
    }
}
