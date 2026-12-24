# fuser

This is [fuser 0.23.0](https://crates.io/crates/fuser/0.23.0), without its integration tests, with one change to the NFS server through which it mounts on macOS (`src/mnt/nfs/nfs4`).

macOS's NFS client shares one open of a file among all processes of a user. When one process closes a file while another is about to lock it, the client may end the open and the lock, and then name them all the same, or name none. The original answers `NFS4ERR_BAD_STATEID`, whereupon the client recovers the state of the whole mount. That recovery may wait for the operation that asked for it, and the mount hangs until it is removed by force. With the change, naming what has ended is no error:

- `CLOSE`, `OPEN_DOWNGRADE` and `LOCKU` succeed, as there is nothing left to do.
- `READ`, `WRITE` and `SETATTR` are done as without an open.
- `LOCK` opens the file again for as long as the lock is held.

To see the change, compare `src` with that of the published crate. Its tests cover it: run `cargo test --lib` in a copy of this folder outside the workspace. Drop this folder and its `[patch.crates-io]` entry in the workspace's `Cargo.toml` once a release of fuser does the same.
