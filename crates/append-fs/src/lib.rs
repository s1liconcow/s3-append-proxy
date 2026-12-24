//! Shared POSIX filesystem on the append service.
//!
//! [`volume::Volume`] keeps a replica of the metadata journal and commits
//! mutations to it. [`vfs::Fs`] adds paths and open files, and each frontend
//! adapts that to one protocol. Any number of gateways can serve a volume.

mod cache;
mod catalog;
pub mod data;
mod frame;
pub mod model;
pub mod ops;
mod store;
pub mod vfs;
pub mod volume;
