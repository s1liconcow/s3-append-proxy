//! What only macOS needs. Its C library reads streams and directories through
//! calls that can be replaced, so neither has a counterpart to the Linux code.

pub mod dirs;
pub mod files;
pub mod guarded;
pub mod paths;
pub mod real;
mod table;
