# raft-proto

This is [raft-proto 0.7.0](https://crates.io/crates/raft-proto/0.7.0) with one change. The code that its build script generates from `proto/eraftpb.proto` is checked in as `src/protos/eraftpb.rs`.

The original needs `protoc` 3.x to build on Apple silicon, for which it bundles none, and Homebrew offers only later versions. `eraftpb.rs` is the unchanged output of the original build on Linux. To update, build the new version there without the `[patch.crates-io]` entry in the workspace's `Cargo.toml` and copy the file from its output directory.
