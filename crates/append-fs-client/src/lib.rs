//! Wire protocol, blocking client and C API for the S3 Append Filesystem.

pub mod client;
mod ffi;
pub mod protocol;

pub use ffi::{fill_stat, BLOCK_SIZE, DEVICE};
pub use client::{Client, Errno, Reply};
