//! Numbers that travel between hosts are those of Linux. macOS numbers most
//! errors, open flags and seek modes differently, so both ends translate.

use crate::protocol::{Request, Response};

impl Request {
    /// Replace this host's numbers by those of the protocol.
    pub fn to_wire(&self) -> std::borrow::Cow<'_, Request> {
        self.renumbered(numbers::flags_to_wire, numbers::whence_to_wire)
    }

    /// Replace the numbers of the protocol by this host's.
    pub fn from_wire(self) -> Request {
        self.renumbered(numbers::flags_from_wire, numbers::whence_from_wire)
            .into_owned()
    }

    fn renumbered(
        &self,
        flags: fn(i32) -> i32,
        whence: fn(i32) -> i32,
    ) -> std::borrow::Cow<'_, Request> {
        use std::borrow::Cow::{Borrowed, Owned};
        if !cfg!(target_os = "macos") {
            return Borrowed(self);
        }
        let mut request = match self {
            Request::Open { .. } | Request::Seek { .. } | Request::Flags { .. } => self.clone(),
            _ => return Borrowed(self),
        };
        match &mut request {
            Request::Open { flags: old, .. } => *old = flags(*old),
            Request::Seek { whence: old, .. } => *old = whence(*old),
            Request::Flags { set, .. } => *set = set.map(flags),
            _ => {}
        }
        Owned(request)
    }
}

impl Response {
    pub fn to_wire(self) -> Response {
        self.renumbered(errno_to_wire, numbers::flags_to_wire)
    }

    pub fn from_wire(self) -> Response {
        self.renumbered(numbers::errno_from_wire, numbers::flags_from_wire)
    }

    fn renumbered(mut self, errno: fn(i32) -> i32, flags: fn(i32) -> i32) -> Response {
        match &mut self {
            Response::Error(old) => *old = errno(*old),
            Response::Opened { flags: old, .. } | Response::Flags(old) => *old = flags(*old),
            _ => {}
        }
        self
    }
}

pub use numbers::errno_to_wire;

#[cfg(not(target_os = "macos"))]
mod numbers {
    pub fn same(number: i32) -> i32 {
        number
    }

    pub use self::{
        same as errno_from_wire, same as errno_to_wire, same as flags_from_wire,
        same as flags_to_wire, same as whence_from_wire, same as whence_to_wire,
    };
}

#[cfg(any(target_os = "macos", test))]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[path = "wire_macos.rs"]
mod macos;
#[cfg(target_os = "macos")]
use macos as numbers;
