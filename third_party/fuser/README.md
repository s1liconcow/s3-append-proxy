# fuser

This is [fuser 0.23.0](https://crates.io/crates/fuser/0.23.0), without its integration tests, with two changes to the NFS server through which it mounts on macOS (`src/mnt/nfs`):

- **Creating a file that exists fails.** When two processes create the same file at once, macOS's NFS client asks the server to create it twice. The original answers the second request with the existing file. The client then miscounts how often the file is open. When one process closes the file, the others lose their locks, and the mount can hang for good. With the change, the second request fails with `NFS4ERR_EXIST`. macOS then looks the file up and opens it, and no program notices.
- **The server outlives an unmount.** The original stops serving as soon as the mount is gone from the mount table. macOS ends its session only after that, so `umount` could wait minutes for an answer. With the change, the server first waits for the client to disconnect.

To see the changes, compare `src` with that of the published crate. To run its tests, run `cargo test --lib` in a copy of this folder outside the workspace. Drop this folder and its `[patch.crates-io]` entry in the workspace's `Cargo.toml` once a release of fuser has both changes.
