//! Consistency check of a volume at one revision.

use crate::{model::*, ops::Errno, vfs::Fs};
use anyhow::{Context, Result};
use s3afs::protocol::Kind;
use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct Report {
    pub files: u64,
    pub dirs: u64,
    pub symlinks: u64,
    /// Fifos, sockets and devices.
    pub special: u64,
    pub bytes: u64,
    pub extents: u64,
    /// Bytes read back and verified, if requested.
    pub verified: u64,
    pub problems: Vec<String>,
}

/// Verify link counts, parents, extents and totals. With `data`, also read
/// every file and verify its checksums.
pub async fn check(fs: &Fs, data: bool) -> Result<Report> {
    fs.volume.synchronize().await?;
    let mut report = Report::default();
    let mut files = Vec::new();
    {
        let state = fs.volume.state();
        let catalog = &state.catalog;
        let mut inodes = HashMap::new();
        for (key, value) in catalog.range(&inode_key(0), &inode_key(u64::MAX)) {
            let inode: Inode = decode(value).context("damaged inode record")?;
            inodes.insert(key_id(key), inode);
        }
        let mut names: HashMap<u64, u32> = HashMap::new();
        let mut subdirs: HashMap<u64, u32> = HashMap::new();
        for (key, value) in catalog.range(&dentry_key(0, b""), &dentry_key(u64::MAX, b"")) {
            let (parent, name) = (key_id(key), String::from_utf8_lossy(dentry_name(key)));
            let (ino, kind) = decode_dentry(value)?;
            *names.entry(ino).or_default() += 1;
            let here = format!("entry {name:?} of directory {parent}");
            match inodes.get(&parent) {
                Some(dir) if dir.kind == Kind::Dir => {}
                _ => report
                    .problems
                    .push(format!("{here} has no parent directory")),
            }
            match inodes.get(&ino) {
                None => report
                    .problems
                    .push(format!("{here} names missing inode {ino}")),
                Some(inode) if inode.kind != kind => {
                    report.problems.push(format!("{here} has the wrong type"));
                }
                Some(inode) if kind == Kind::Dir => {
                    *subdirs.entry(parent).or_default() += 1;
                    if inode.parent != parent {
                        report
                            .problems
                            .push(format!("directory {ino} has the wrong parent"));
                    }
                }
                Some(_) => {}
            }
        }
        for (ino, inode) in &inodes {
            let links = names.get(ino).copied().unwrap_or(0);
            let expected = match inode.kind {
                Kind::Dir => {
                    report.dirs += 1;
                    let removed = inode.nlink == 0;
                    if links != u32::from(*ino != ROOT && !removed) {
                        report
                            .problems
                            .push(format!("directory {ino} has {links} names"));
                    }
                    let subdirs = subdirs.get(ino).copied().unwrap_or(0);
                    subdirs + if removed { 0 } else { 2 }
                }
                Kind::File => {
                    report.files += 1;
                    report.bytes += inode.size;
                    files.push((*ino, inode.size));
                    links
                }
                Kind::Symlink => {
                    report.symlinks += 1;
                    links
                }
                _ => {
                    report.special += 1;
                    links
                }
            };
            if inode.nlink != expected {
                report.problems.push(format!(
                    "inode {ino} records {} links instead of {expected}",
                    inode.nlink
                ));
            }
            let orphaned = catalog.get(&orphan_key(*ino)).is_some();
            if orphaned != (inode.nlink == 0) {
                report
                    .problems
                    .push(format!("inode {ino} has a wrong orphan record"));
            }
        }
        let mut previous = (0, 0);
        for (key, value) in catalog.range(&extent_key(0, 0), &extent_key(u64::MAX, 0)) {
            let (ino, start) = (key_id(key), key_tail(key));
            let extent = Extent::decode(value).context("damaged extent record")?;
            let end = start + u64::from(extent.len);
            report.extents += 1;
            if !inodes
                .get(&ino)
                .is_some_and(|i| i.kind == Kind::File && end <= i.size)
            {
                report
                    .problems
                    .push(format!("inode {ino} has an extent outside the file"));
            }
            if previous.0 == ino && previous.1 > start {
                report
                    .problems
                    .push(format!("inode {ino} has overlapping extents"));
            }
            previous = (ino, end);
        }
        let (low, high) = grants();
        for (key, value) in catalog.range(&low, &high) {
            let session = key_id(key);
            decode::<Grant>(value).context("damaged grant record")?;
            if catalog.get(&session_key(session)).is_none() {
                report
                    .problems
                    .push(format!("session {session:016x} ended but holds a grant"));
            }
        }
        let control: Control = decode(catalog.get(&control_key()).context("missing totals")?)?;
        if (control.inodes, control.bytes) != (inodes.len() as u64, report.bytes) {
            report.problems.push("the volume totals are wrong".into());
        }
        if inodes.keys().any(|ino| *ino >= control.next_ino) {
            report.problems.push("the inode allocator is behind".into());
        }
    }
    for (ino, size) in files.iter().filter(|_| data) {
        let mut offset = 0;
        while offset < *size {
            match fs.volume.read(*ino, offset, 4 << 20, None).await {
                Ok(bytes) if bytes.is_empty() => break,
                Ok(bytes) => {
                    offset += bytes.len() as u64;
                    report.verified += bytes.len() as u64;
                }
                // Deleted since the snapshot.
                Err(Errno(libc::ESTALE)) => break,
                Err(error) => {
                    report
                        .problems
                        .push(format!("inode {ino} at {offset}: {error}"));
                    break;
                }
            }
        }
    }
    Ok(report)
}
