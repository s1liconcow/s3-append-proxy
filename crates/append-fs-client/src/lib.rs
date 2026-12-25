//! Wire protocol, blocking client and C API for the S3 Append Filesystem.

pub mod client;
mod ffi;
pub mod protocol;
pub mod sys;
pub mod wire;

pub use client::{Client, Errno, Reply};
pub use ffi::{fill_stat, BLOCK_SIZE, DEVICE};
