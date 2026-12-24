//! Shared POSIX filesystem on the append service.
//!
//! [`volume::Volume`] keeps a replica of the metadata journal and commits
//! mutations to it. [`vfs::Fs`] adds paths and open files, and each frontend
//! adapts that to one protocol. Any number of gateways can serve a volume.

pub mod agent;
mod cache;
mod catalog;
pub mod check;
pub mod data;
mod frame;
pub mod fuse;
pub mod grant;
pub mod http;
mod lend;
#[cfg(target_os = "macos")]
mod macos;
pub mod model;
pub mod nfs;
pub mod ops;
mod readers;
mod store;
mod tags;
pub mod vfs;
pub mod volume;
