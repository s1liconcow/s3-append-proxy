//! The shared core under concurrent gateways, faults and restarts.

mod common;

use append_fs::{
    data::WriteOptions,
    grant::GrantOptions,
    model::ROOT,
    ops::{Cred, Errno, New},
    vfs::Fs,
    volume::Options,
};
use bytes::Bytes;
use common::{Random, Service};
use s3afs::protocol::{device, device_parts, Kind, Lock, LockClass, LockKind, SetAttr};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

/// Short epochs, so that every test crosses many checkpoints. Gateways ask for
/// read grants at the first chance.
fn options() -> Options {
    Options {
        epoch_batches: 7,
        cache_bytes: 1 << 20,
        grant: GrantOptions {
            probes: 1,
            quiet: Duration::from_millis(50),
            ..GrantOptions::default()
        },
        ..Options::default()
    }
}

async fn write(fs: &Fs, ino: u64, at: Option<u64>, data: Vec<u8>) -> Result<(u64, u64), Errno> {
    let handle = fs.open(&Cred::root(), ino, libc::O_RDWR).await?;
    handle.write(at, data.into(), None, false).await
}

#[derive(Clone, Default)]
struct Model {
    files: BTreeMap<u64, Vec<u8>>,
    /// Directory inode to its entries.
    dirs: BTreeMap<u64, BTreeMap<Vec<u8>, u64>>,
}

impl Model {
    fn links(&self, ino: u64) -> usize {
        self.dirs
            .values()
            .flat_map(BTreeMap::values)
            .filter(|i| **i == ino)
            .count()
    }

    fn below(&self, dir: u64, ancestor: u64) -> bool {
        dir == ancestor
            || self.dirs[&ancestor]
                .values()
                .any(|child| self.dirs.contains_key(child) && self.below(dir, *child))
    }

    async fn check(&self, fs: &Fs) {
        for (dir, entries) in &self.dirs {
            let listed: BTreeMap<_, _> = fs.list(*dir).await.unwrap()[2..]
                .iter()
                .map(|entry| (entry.name.clone(), entry.ino))
                .collect();
            assert_eq!(listed, *entries);
            let subdirs = entries
                .values()
                .filter(|ino| self.dirs.contains_key(ino))
                .count();
            assert_eq!(fs.getattr(*dir).await.unwrap().nlink as usize, 2 + subdirs);
        }
        let mut bytes = 0;
        for (ino, data) in &self.files {
            let attr = fs.getattr(*ino).await.unwrap();
            assert_eq!(attr.size, data.len() as u64);
            assert_eq!(attr.nlink as usize, self.links(*ino));
            let read = fs.volume.read(*ino, 0, data.len() + 9, None).await.unwrap();
            assert!(read == data[..], "contents of inode {ino} differ");
            bytes += attr.size;
        }
        assert!(fs.statfs().await.unwrap().used >= bytes);
    }
}

/// Apply random operations through alternating gateways and compare every
/// result with an in-memory tree.
#[tokio::test(flavor = "multi_thread")]
async fn gateways_agree_with_a_reference_model_under_faults() {
    let service = Service::start().await;
    let mut gateways = Vec::new();
    for writeback in [false, false, true] {
        gateways.push(
            service
                .mount(Options {
                    writeback,
                    ..options()
                })
                .await,
        );
    }
    service.faults.rate.store(8, Ordering::Relaxed);
    let mut random = Random(41);
    let mut model = Model::default();
    model.dirs.insert(ROOT, BTreeMap::new());
    let cred = Cred::root();
    for step in 0..700 {
        // Stay on one gateway for a while, so that it gets a grant.
        if step % 20 == 0 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        let fs = &gateways[if step % 20 < 10 {
            step / 20 % 3
        } else {
            random.below(3) as usize
        }];
        let dirs: Vec<u64> = model.dirs.keys().copied().collect();
        let dir = dirs[random.below(dirs.len() as u64) as usize];
        let other = dirs[random.below(dirs.len() as u64) as usize];
        let name = |n: u64| format!("n{n}").into_bytes();
        let (a, b) = (name(random.below(6)), name(random.below(6)));
        let files: Vec<u64> = model.files.keys().copied().collect();
        let file = (!files.is_empty()).then(|| files[random.below(files.len() as u64) as usize]);
        let found = model.dirs[&dir].get(&a).copied();
        match (random.below(14), file) {
            (0 | 1, _) => {
                let result = fs.create(&cred, dir, &a, New::File, 0o644).await;
                match found {
                    Some(_) => assert_eq!(result, Err(Errno(libc::EEXIST))),
                    None => {
                        let ino = result.unwrap().ino;
                        model.files.insert(ino, vec![]);
                        model.dirs.get_mut(&dir).unwrap().insert(a, ino);
                    }
                }
            }
            (2, _) => {
                let result = fs.create(&cred, dir, &a, New::Dir, 0o755).await;
                match found {
                    Some(_) => assert_eq!(result, Err(Errno(libc::EEXIST))),
                    None => {
                        let ino = result.unwrap().ino;
                        model.dirs.insert(ino, BTreeMap::new());
                        model.dirs.get_mut(&dir).unwrap().insert(a, ino);
                    }
                }
            }
            (3, _) => {
                let is_dir = found.is_some_and(|ino| model.dirs.contains_key(&ino));
                let result = fs.unlink(&cred, dir, &a, is_dir).await;
                match found {
                    None => assert_eq!(result, Err(Errno(libc::ENOENT))),
                    Some(ino) if is_dir && !model.dirs[&ino].is_empty() => {
                        assert_eq!(result, Err(Errno(libc::ENOTEMPTY)))
                    }
                    Some(ino) => {
                        result.unwrap();
                        model.dirs.get_mut(&dir).unwrap().remove(&a);
                        model.dirs.remove(&ino);
                        if model.links(ino) == 0 {
                            model.files.remove(&ino);
                        }
                    }
                }
            }
            (4 | 5, _) => {
                let result = fs.rename(&cred, (dir, &a), (other, &b), false).await;
                let target = model.dirs[&other].get(&b).copied();
                let is_dir = |ino: Option<u64>| ino.map(|ino| model.dirs.contains_key(&ino));
                let expected = match (found, target) {
                    (None, _) => Err(libc::ENOENT),
                    (Some(x), Some(y)) if x == y => Ok(false),
                    (Some(x), _) if is_dir(found) == Some(true) && model.below(other, x) => {
                        Err(libc::EINVAL)
                    }
                    _ => match (is_dir(found), is_dir(target)) {
                        (Some(true), Some(false)) => Err(libc::ENOTDIR),
                        (Some(false), Some(true)) => Err(libc::EISDIR),
                        (_, Some(true)) if !model.dirs[&target.unwrap()].is_empty() => {
                            Err(libc::ENOTEMPTY)
                        }
                        _ => Ok(true),
                    },
                };
                assert_eq!(result, expected.map(|_| ()).map_err(Errno), "step {step}");
                if expected == Ok(true) {
                    model.dirs.get_mut(&dir).unwrap().remove(&a);
                    model
                        .dirs
                        .get_mut(&other)
                        .unwrap()
                        .insert(b, found.unwrap());
                    if let Some(victim) = target {
                        model.dirs.remove(&victim);
                        if model.links(victim) == 0 {
                            model.files.remove(&victim);
                        }
                    }
                }
            }
            (6, Some(ino)) => {
                let result = fs.link(&cred, ino, dir, &a).await;
                match found {
                    Some(_) => assert_eq!(result, Err(Errno(libc::EEXIST))),
                    None => {
                        result.unwrap();
                        model.dirs.get_mut(&dir).unwrap().insert(a, ino);
                    }
                }
            }
            (7, Some(ino)) => {
                let size = random.below(120_000);
                let set = SetAttr {
                    size: Some(size),
                    ..SetAttr::default()
                };
                fs.setattr(&cred, ino, set, false, None).await.unwrap();
                model.files.get_mut(&ino).unwrap().resize(size as usize, 0);
            }
            (8..=12, Some(ino)) => {
                let limit = [600, 20_000, 150_000][random.below(3) as usize];
                let length = 1 + random.below(limit) as usize;
                let data = random.bytes(length);
                let contents = model.files.get_mut(&ino).unwrap();
                let at =
                    (random.below(3) > 0).then(|| random.below(contents.len() as u64 + 70_000));
                let (start, count) = write(fs, ino, at, data.clone()).await.unwrap();
                assert_eq!(
                    (start, count),
                    (at.unwrap_or(contents.len() as u64), length as u64)
                );
                let (start, end) = (start as usize, start as usize + length);
                contents.resize(contents.len().max(end), 0);
                contents[start..end].copy_from_slice(&data);
                // Buffered writes are visible here at once and elsewhere after a flush.
                let size = contents.len() as u64;
                assert_eq!(fs.getattr(ino).await.unwrap().size, size);
            }
            (_, Some(ino)) => {
                let data = &model.files[&ino];
                let start = random.below(data.len() as u64 + 10) as usize;
                let length = random.below(200_000) as usize;
                let read = fs
                    .volume
                    .read(ino, start as u64, length, None)
                    .await
                    .unwrap();
                let end = data.len().min(start + length);
                assert!(read == data[start.min(end)..end], "step {step}");
            }
            _ => {}
        }
        if step % 140 == 139 {
            for fs in &gateways {
                model.check(fs).await;
            }
        }
    }
    assert!(service.faults.injected.load(Ordering::Relaxed) > 100);
    service.faults.rate.store(0, Ordering::Relaxed);
    drop(gateways);
    // A gateway that replays only the last epoch finds the same tree.
    let fresh = service.mount(options()).await;
    model.check(&fresh).await;
    let inodes: Vec<u64> = model.files.keys().copied().collect();
    for ino in inodes {
        fresh.volume.repack(ino).await.unwrap();
    }
    model.check(&fresh).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_appends_commit_exactly_once_despite_lost_replies() {
    let service = Service::start().await;
    let mut gateways = Vec::new();
    for _ in 0..3 {
        gateways.push(service.mount(options()).await);
    }
    let ino = gateways[0]
        .create(&Cred::root(), ROOT, b"log", New::File, 0o644)
        .await
        .unwrap()
        .ino;
    service.faults.rate.store(10, Ordering::Relaxed);
    const RECORD: usize = 100;
    let mut writers = Vec::new();
    for writer in 0..12 {
        let fs = gateways[writer % 3].clone();
        writers.push(tokio::spawn(async move {
            let mut starts = Vec::new();
            for record in 0..30 {
                let text = format!("{:0>1$}\n", writer * 1000 + record, RECORD - 1);
                let data = text.into_bytes();
                starts.push((write(&fs, ino, None, data.clone()).await.unwrap().0, data));
            }
            starts
        }));
    }
    let mut placed = BTreeMap::new();
    for writer in writers {
        for (start, data) in writer.await.unwrap() {
            assert!(
                placed.insert(start, data).is_none(),
                "offsets must be unique"
            );
        }
    }
    service.faults.rate.store(0, Ordering::Relaxed);
    let expected: Vec<u8> = placed.into_values().flatten().collect();
    assert_eq!(expected.len(), 12 * 30 * RECORD);
    for fs in &gateways {
        assert!(fs.volume.read(ino, 0, 1 << 20, None).await.unwrap() == expected);
    }
}

/// One caller commits for all that wait, and must not stop when it gives up.
#[tokio::test(flavor = "multi_thread")]
async fn callers_that_give_up_do_not_stop_the_others() {
    let service = Service::start().await;
    let fs = service.mount(options()).await;
    let root = Cred::root();
    let attr = fs.create(&root, ROOT, b"log", New::File, 0o644).await;
    let ino = attr.unwrap().ino;
    let mut tasks = tokio::task::JoinSet::new();
    for caller in 0..4 {
        let fs = fs.clone();
        tasks.spawn(async move {
            let mut random = Random(caller + 1);
            let mut landed = 0;
            for _ in 0..150 {
                let patience = Duration::from_micros(random.below(1500));
                let append = write(&fs, ino, None, vec![b'x']);
                if let Ok(result) = tokio::time::timeout(patience, append).await {
                    result.unwrap();
                    landed += 1;
                }
            }
            landed
        });
    }
    let landed: u64 = tasks.join_all().await.into_iter().sum();
    let last = write(&fs, ino, None, vec![b'x']);
    let last = tokio::time::timeout(Duration::from_secs(10), last).await;
    let (offset, _) = last.expect("commits have stopped").unwrap();
    assert!((landed..=600).contains(&offset), "{landed} but {offset}");
}

#[tokio::test(flavor = "multi_thread")]
async fn racing_exclusive_creates_have_one_winner() {
    let service = Service::start().await;
    let (a, b) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    for round in 0..20 {
        let name = format!("lock{round}").into_bytes();
        let cred = Cred::root();
        let (x, y) = tokio::join!(
            a.create(&cred, ROOT, &name, New::Dir, 0o700),
            b.create(&cred, ROOT, &name, New::Dir, 0o700)
        );
        assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
        assert_eq!(x.err().or(y.err()), Some(Errno(libc::EEXIST)));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retried_append_returns_its_original_offset_through_any_gateway() {
    let service = Service::start().await;
    let (a, b) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let cred = Cred::root();
    let ino = a
        .create(&cred, ROOT, b"log", New::File, 0o600)
        .await
        .unwrap()
        .ino;
    let append = |fs: Fs, data: &'static [u8], key: &str| {
        let key = Some(key.to_owned());
        async move {
            let handle = fs.open(&Cred::root(), ino, libc::O_WRONLY).await?;
            handle
                .write(None, Bytes::from_static(data), key, false)
                .await
        }
    };
    assert_eq!(append(a.clone(), b"one", "1").await, Ok((0, 3)));
    assert_eq!(append(b.clone(), b"two", "2").await, Ok((3, 3)));
    for n in 0..20u32 {
        write(&a, ino, None, n.to_be_bytes().to_vec())
            .await
            .unwrap();
    }
    assert_eq!(append(b.clone(), b"one", "1").await, Ok((0, 3)));
    assert_eq!(
        append(b.clone(), b"other", "1").await,
        Err(Errno(libc::EEXIST))
    );
    assert_eq!(a.getattr(ino).await.unwrap().size, 86);
}

#[tokio::test(flavor = "multi_thread")]
async fn unlinked_files_stay_readable_until_closed_then_free_their_space() {
    let service = Service::start().await;
    let options = Options {
        lease: Duration::from_millis(600),
        ..options()
    };
    let (a, b) = (
        service.mount(options.clone()).await,
        service.mount(options).await,
    );
    let cred = Cred::root();
    let handle = a
        .open_name(&cred, ROOT, b"f", libc::O_RDWR | libc::O_CREAT, 0o600)
        .await
        .unwrap();
    handle
        .write(Some(0), vec![7; 50_000].into(), None, false)
        .await
        .unwrap();
    b.unlink(&cred, ROOT, b"f", false).await.unwrap();
    // Several lease periods pass, in which both gateways try to reap.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(handle.read(49_999, 10).await.unwrap(), vec![7]);
    assert_eq!(b.statfs().await.unwrap().used, 50_000);
    assert_eq!(
        b.open(&cred, handle.ino, 0).await.err(),
        Some(Errno(libc::ENOENT))
    );
    let ino = handle.ino;
    drop(handle);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let usage = b.statfs().await.unwrap();
    assert_eq!((usage.used, usage.inodes), (0, 1));
    assert_eq!(a.getattr(ino).await, Err(Errno(libc::ESTALE)));
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_directories_stay_open_but_take_no_entries() {
    let service = Service::start().await;
    let options = Options {
        lease: Duration::from_millis(600),
        ..options()
    };
    let (a, b) = (
        service.mount(options.clone()).await,
        service.mount(options).await,
    );
    let cred = Cred::root();
    let mut open = Vec::new();
    for name in [b"gone", b"over"] {
        let dir = a.create(&cred, ROOT, name, New::Dir, 0o755).await.unwrap();
        open.push(a.open(&cred, dir.ino, 0).await.unwrap());
    }
    b.create(&cred, ROOT, b"new", New::Dir, 0o755)
        .await
        .unwrap();
    b.unlink(&cred, ROOT, b"gone", true).await.unwrap();
    b.rename(&cred, (ROOT, b"new"), (ROOT, b"over"), false)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let missing = Err(Errno(libc::ENOENT));
    for dir in &open {
        assert_eq!(a.getattr(dir.ino).await.unwrap().nlink, 0);
        assert_eq!(a.create(&cred, dir.ino, b"x", New::File, 0).await, missing);
        let report = append_fs::check::check(&b, false).await.unwrap();
        assert_eq!(report.problems, [""; 0]);
    }
    assert_eq!(a.getattr(ROOT).await.unwrap().nlink, 3);
    drop(open);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(b.statfs().await.unwrap().inodes, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unlinked_file_opens_again_only_where_it_is_open() {
    let service = Service::start().await;
    let (a, b) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let cred = Cred::root();
    let flags = libc::O_RDWR | libc::O_CREAT;
    let first = a.open_name(&cred, ROOT, b"f", flags, 0o600).await.unwrap();
    first
        .write(None, Bytes::from_static(b"text"), None, false)
        .await
        .unwrap();
    a.unlink(&cred, ROOT, b"f", false).await.unwrap();
    let again = a.open(&cred, first.ino, libc::O_RDONLY).await.unwrap();
    drop(first);
    assert_eq!(again.read(0, 10).await.unwrap(), "text");
    let elsewhere = b.open(&cred, again.ino, libc::O_RDONLY).await;
    assert_eq!(elsewhere.err(), Some(Errno(libc::ENOENT)));
}

#[tokio::test(flavor = "multi_thread")]
async fn special_files_keep_their_type_and_number() {
    let service = Service::start().await;
    let (a, b) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let (root, user) = (Cred::root(), Cred::new(100, 100, [].into()));
    let tmp = a.create(&root, ROOT, b"tmp", New::Dir, 0o1777).await;
    let tmp = tmp.unwrap().ino;
    let number = device(259, 70_000).unwrap();
    assert_eq!(device_parts(number), (259, 70_000));
    assert_eq!(device(1 << 12, 0), None);
    for (name, kind) in [
        ("fifo", Kind::Fifo),
        ("socket", Kind::Socket),
        ("char", Kind::Char),
        ("block", Kind::Block),
    ] {
        let is_device = matches!(kind, Kind::Char | Kind::Block);
        let new = || New::Special(kind, number);
        let made = a.create(&user, tmp, name.as_bytes(), new(), 0o640).await;
        let made = if is_device {
            assert_eq!(made, Err(Errno(libc::EPERM)));
            a.create(&root, tmp, name.as_bytes(), new(), 0o640).await
        } else {
            made
        };
        let made = made.unwrap();
        let seen = b.lookup(&root, tmp, name.as_bytes()).await.unwrap();
        assert_eq!(seen, made);
        let expected = (kind, 0o640, 1, if is_device { number } else { 0 });
        assert_eq!((seen.kind, seen.mode, seen.nlink, seen.rdev), expected);
        let opened = b.open(&root, seen.ino, libc::O_RDWR).await;
        assert_eq!(opened.err(), Some(Errno(libc::ENXIO)));
    }
    let report = append_fs::check::check(&b, true).await.unwrap();
    assert_eq!((report.special, report.problems.len()), (4, 0));
    // A new gateway reads the same from a checkpoint.
    let fresh = service.mount(options()).await;
    let names = [b"fifo".as_slice(), b"block"];
    for name in names {
        let before = b.lookup(&root, tmp, name).await;
        assert_eq!(fresh.lookup(&root, tmp, name).await, before);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ranges_can_be_allocated_and_cleared() {
    let service = Service::start().await;
    let (a, b) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let cred = Cred::root();
    let flags = libc::O_RDWR | libc::O_CREAT;
    let file = a.open_name(&cred, ROOT, b"f", flags, 0o6755).await.unwrap();
    let mut random = Random(5);
    let mut model = random.bytes(200_000);
    let data = model.clone().into();
    file.write(Some(0), data, None, false).await.unwrap();
    for round in 0..40 {
        let start = random.below(250_000);
        let end = start + 1 + random.below(60_000);
        let (clear, grow) = (round % 3 > 0, round % 3 < 2);
        file.allocate((start, end), clear, grow, None)
            .await
            .unwrap();
        let (start, end) = (start as usize, end as usize);
        if grow {
            model.resize(model.len().max(end), 0);
        }
        if clear {
            let size = model.len();
            model[start.min(size)..end.min(size)].fill(0);
        }
        let read = b.volume.read(file.ino, 0, 1 << 20, None).await.unwrap();
        assert!(read == model, "round {round}");
    }
    let mode = || async { b.getattr(file.ino).await.unwrap().mode };
    assert_eq!(mode().await, 0o6755);
    file.allocate((0, 1), true, false, Some(0)).await.unwrap();
    assert_eq!(mode().await, 0o755);
    // Without permission to execute, the group's bit stays for a member of the group.
    let set = SetAttr {
        mode: Some(0o2644),
        ..SetAttr::default()
    };
    a.setattr(&cred, file.ino, set, true, None).await.unwrap();
    file.allocate((0, 1), true, false, Some(0)).await.unwrap();
    assert_eq!(mode().await, 0o2644);
    file.allocate((0, 1), true, false, Some(1)).await.unwrap();
    assert_eq!(mode().await, 0o644);
    let reader = a.open(&cred, file.ino, libc::O_RDONLY).await.unwrap();
    let refused = reader.allocate((0, 1), false, true, None).await;
    assert_eq!(refused, Err(Errno(libc::EBADF)));
    // The volume holds 1 TiB, so no file can be larger.
    let size = (1 << 40) + 1;
    let huge = file.allocate((0, size), false, true, None).await;
    assert_eq!(huge, Err(Errno(libc::ENOSPC)));
    let end = write(&b, file.ino, Some(size - 1), vec![1]).await;
    assert_eq!(end, Err(Errno(libc::EFBIG)));
    let report = append_fs::check::check(&b, true).await.unwrap();
    assert_eq!(report.problems, [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_wait_for_room_in_the_append_service() {
    let service = Service::start().await;
    let hasty = Options {
        deadline: Duration::from_millis(100),
        ..options()
    };
    let (patient, hasty) = (service.mount(options()).await, service.mount(hasty).await);
    let cred = Cred::root();
    let flags = libc::O_RDWR | libc::O_CREAT;
    let file = patient.open_name(&cred, ROOT, b"f", flags, 0o644).await;
    let ino = file.unwrap().ino;
    // One travels in the journal and the other in an object of its own.
    for size in [100, 100_000] {
        service.faults.full.store(true, Ordering::SeqCst);
        let refused = write(&hasty, ino, Some(0), vec![1; size]).await;
        assert_eq!(refused, Err(Errno(libc::ENOSPC)));
        let writer = tokio::spawn({
            let patient = patient.clone();
            async move { write(&patient, ino, Some(0), vec![2; size]).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!writer.is_finished());
        service.faults.full.store(false, Ordering::SeqCst);
        writer.await.unwrap().unwrap();
        let read = hasty.volume.read(ino, 0, size, None).await.unwrap();
        assert!(read == vec![2; size]);
    }
}

fn exclusive(owner: u64) -> Lock {
    Lock {
        class: LockClass::Posix,
        kind: LockKind::Exclusive,
        owner,
        start: 10,
        end: 20,
        pid: 5,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn locks_exclude_other_gateways_and_a_dead_gateway_loses_them() {
    let service = Service::start().await;
    let options = Options {
        lease: Duration::from_millis(600),
        ..options()
    };
    let a = service.mount(options.clone()).await;
    let b = service.mount(options.clone()).await;
    let cred = Cred::root();
    let ino = a
        .create(&cred, ROOT, b"f", New::File, 0o600)
        .await
        .unwrap()
        .ino;
    a.lock(ino, exclusive(1), false, 0).await.unwrap();
    assert_eq!(
        b.lock(ino, exclusive(1), false, 0).await,
        Err(Errno(libc::EAGAIN))
    );
    assert_eq!(b.get_lock(ino, &exclusive(1)).await, Ok(Some(exclusive(1))));
    let waiter = tokio::spawn({
        let b = b.clone();
        async move { b.lock(ino, exclusive(1), true, 0).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished());
    a.unlock(ino, LockClass::Posix, 1, 0).await;
    waiter.await.unwrap().unwrap();

    // Dropping the volume stops its renewals without releasing anything.
    drop(b);
    let waited = tokio::time::timeout(Duration::from_secs(5), a.lock(ino, exclusive(1), true, 0));
    waited.await.expect("the lease must expire").unwrap();
    assert_eq!(a.volume.lease(), 0, "a live gateway keeps its lease");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_gateway_cannot_use_old_handles() {
    let service = Service::start().await;
    let quick = Options {
        lease: Duration::from_millis(400),
        ..options()
    };
    // This gateway renews far too slowly for its peer.
    let slow = service.mount(options()).await;
    let cred = Cred::root();
    let flags = libc::O_RDWR | libc::O_CREAT;
    let handle = slow
        .open_name(&cred, ROOT, b"f", flags, 0o600)
        .await
        .unwrap();
    handle
        .write(Some(0), Bytes::from_static(b"kept"), None, false)
        .await
        .unwrap();
    let peer = service.mount(quick).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let late = handle
        .write(Some(0), Bytes::from_static(b"lost"), None, false)
        .await;
    assert_eq!(late, Err(Errno(libc::ESTALE)));
    assert_eq!(handle.read(0, 4).await, Err(Errno(libc::ESTALE)));
    let again = slow
        .open_name(&cred, ROOT, b"f", flags, 0o600)
        .await
        .unwrap();
    assert_eq!(again.read(0, 9).await.unwrap(), "kept");
    again
        .write(None, Bytes::from_static(b"!"), None, false)
        .await
        .unwrap();
    assert_eq!(peer.getattr(again.ino).await.unwrap().size, 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_reads_are_retried_and_never_returned() {
    let service = Service::start().await;
    let writer = service.mount(options()).await;
    let cred = Cred::root();
    let ino = writer
        .create(&cred, ROOT, b"f", New::File, 0o600)
        .await
        .unwrap()
        .ino;
    let data = Random(3).bytes(3_000_000);
    write(&writer, ino, Some(0), data.clone()).await.unwrap();
    let reader = service.mount(options()).await;
    service.faults.corrupt.store(30, Ordering::Relaxed);
    let mut failures = 0;
    for start in (0..data.len()).step_by(100_000) {
        match reader.volume.read(ino, start as u64, 100_000, None).await {
            Ok(bytes) => assert!(bytes == data[start..(start + 100_000).min(data.len())]),
            Err(error) => {
                assert_eq!(error, Errno(libc::EIO));
                failures += 1;
            }
        }
    }
    assert!(failures < 10);
    service.faults.corrupt.store(100, Ordering::Relaxed);
    let other = service.mount(options()).await;
    assert_eq!(
        other.volume.read(ino, 0, 10, None).await,
        Err(Errno(libc::EIO))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn many_small_appends_are_repacked_into_few_extents() {
    let service = Service::start().await;
    let fs = service.mount(Options::default()).await;
    let cred = Cred::root();
    let ino = fs
        .create(&cred, ROOT, b"f", New::File, 0o600)
        .await
        .unwrap()
        .ino;
    let mut expected = Vec::new();
    for n in 0..400usize {
        let data = vec![n as u8; 1000 + n];
        write(&fs, ino, None, data.clone()).await.unwrap();
        expected.extend(data);
    }
    fs.volume.repack(ino).await.unwrap();
    assert!(fs.volume.stats.repacked.load(Ordering::Relaxed) > 100_000);
    let fresh = service.mount(Options::default()).await;
    assert!(
        fresh
            .volume
            .read(ino, 0, expected.len(), None)
            .await
            .unwrap()
            == expected
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn write_back_commits_in_order_and_reports_failures_once() {
    let service = Service::start().await;
    let lazy = Options {
        writeback: true,
        ..options()
    };
    let (writer, reader) = (service.mount(lazy).await, service.mount(options()).await);
    let cred = Cred::root();
    let flags = libc::O_RDWR | libc::O_CREAT;
    let handle = writer
        .open_name(&cred, ROOT, b"f", flags, 0o600)
        .await
        .unwrap();
    let data = Random(5).bytes(11_000_000);
    for (index, part) in data.chunks(300_000).enumerate() {
        let at = index as u64 * 300_000;
        handle
            .write(Some(at), part.to_vec().into(), None, false)
            .await
            .unwrap();
    }
    handle.sync().await.unwrap();
    assert!(
        reader
            .volume
            .read(handle.ino, 0, data.len(), None)
            .await
            .unwrap()
            == data
    );
    // A buffered write that is never synced still reaches other gateways.
    handle
        .write(Some(0), Bytes::from_static(b"late"), None, false)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(
        reader.volume.read(handle.ino, 0, 4, None).await.unwrap(),
        "late"
    );

    handle
        .write(Some(0), Bytes::from_static(b"gone"), None, false)
        .await
        .unwrap();
    let options = WriteOptions {
        at: Some(0),
        behind: true,
        lease: 99,
        clear_ids: false,
        key: None,
    };
    writer
        .volume
        .write(handle.ino, Bytes::from_static(b"bad"), options)
        .await
        .unwrap();
    assert_eq!(writer.getattr(handle.ino).await.unwrap().size, 11_000_000);
    assert_eq!(handle.sync().await, Err(Errno(libc::ESTALE)));
    assert_eq!(handle.sync().await, Ok(()));
    assert_eq!(
        reader.volume.read(handle.ino, 0, 4, None).await.unwrap(),
        "gone"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn permissions_follow_the_callers_identity() {
    let service = Service::start().await;
    let fs = service.mount(options()).await;
    let root = Cred::root();
    let (alice, bob) = (
        Cred::new(100, 100, [7].into()),
        Cred::new(200, 200, [].into()),
    );
    let tmp = fs
        .create(&root, ROOT, b"tmp", New::Dir, 0o1777)
        .await
        .unwrap()
        .ino;
    let shared = fs
        .create(&root, ROOT, b"shared", New::Dir, 0o2770)
        .await
        .unwrap()
        .ino;
    let group = SetAttr {
        gid: Some(7),
        ..SetAttr::default()
    };
    fs.setattr(&root, shared, group, false, None).await.unwrap();
    let denied = Err(Errno(libc::EACCES));
    assert_eq!(fs.create(&bob, ROOT, b"x", New::File, 0o600).await, denied);
    assert_eq!(
        fs.create(&bob, shared, b"x", New::File, 0o600).await,
        denied
    );
    let file = fs
        .create(&alice, shared, b"x", New::File, 0o640)
        .await
        .unwrap();
    assert_eq!((file.uid, file.gid), (100, 7));
    assert_eq!(fs.lookup(&bob, shared, b"x").await, denied);

    let file = fs
        .create(&alice, tmp, b"mine", New::File, 0o644)
        .await
        .unwrap();
    let not_owner = Err(Errno(libc::EPERM));
    assert_eq!(fs.unlink(&bob, tmp, b"mine", false).await, not_owner);
    assert_eq!(
        fs.rename(&bob, (tmp, b"mine"), (tmp, b"m"), false).await,
        not_owner
    );
    assert!(fs.open(&bob, file.ino, libc::O_RDONLY).await.is_ok());
    assert_eq!(
        fs.open(&bob, file.ino, libc::O_RDWR).await.err(),
        Some(Errno(libc::EACCES))
    );
    let open = fs.open(&alice, file.ino, libc::O_RDWR).await.unwrap();
    let mode = |mode| SetAttr {
        mode: Some(mode),
        ..SetAttr::default()
    };
    assert!(fs
        .setattr(&bob, file.ino, mode(0o777), false, None)
        .await
        .is_err());
    fs.setattr(&alice, file.ino, mode(0), false, None)
        .await
        .unwrap();
    open.write(None, Bytes::from_static(b"still open"), None, true)
        .await
        .unwrap();
    assert!(fs.open(&alice, file.ino, libc::O_RDONLY).await.is_err());
    let names: BTreeSet<_> = fs
        .list(tmp)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(
        names,
        [b".".to_vec(), b"..".to_vec(), b"mine".to_vec()].into()
    );
    assert_eq!(fs.getattr(tmp).await.unwrap().kind, Kind::Dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn set_id_bits_go_when_others_change_a_file() {
    let service = Service::start().await;
    let fs = service.mount(options()).await;
    let (root, user) = (Cred::root(), Cred::new(100, 100, [].into()));
    let size = SetAttr {
        size: Some(0),
        ..SetAttr::default()
    };
    let owner = SetAttr {
        uid: Some(7),
        ..SetAttr::default()
    };
    // The set-group-ID bit means nothing without permission to execute.
    for (index, (before, after)) in [(0o6777, 0o777), (0o6767, 0o2767)].into_iter().enumerate() {
        for change in 0..5 {
            let name = format!("{index}-{change}");
            let name = name.as_bytes();
            let file = fs.create(&root, ROOT, name, New::File, before).await;
            let ino = file.unwrap().ino;
            for (cred, expected) in [(&root, before), (&user, after)] {
                let flags = libc::O_WRONLY | libc::O_TRUNC;
                match change {
                    0 => drop(fs.open(cred, ino, flags).await.unwrap()),
                    1 => {
                        let flags = flags | libc::O_CREAT;
                        drop(fs.open_name(cred, ROOT, name, flags, 0).await.unwrap());
                    }
                    2 => drop(fs.setattr(cred, ino, size, false, None).await.unwrap()),
                    3 => {
                        let file = fs.open(cred, ino, libc::O_WRONLY).await.unwrap();
                        let data = Bytes::from_static(b"x");
                        let clear = !cred.keeps_ids;
                        file.write(None, data, None, clear).await.unwrap();
                    }
                    // A new owner is reason enough, whoever sets it.
                    _ if cred.uid != 0 => {
                        fs.setattr(&root, ino, owner, false, None).await.unwrap();
                    }
                    _ => {}
                }
                let mode = fs.getattr(ino).await.unwrap().mode;
                assert_eq!(mode, expected, "change {change} of {before:o}");
            }
        }
    }
}

/// Several clients pass a growing file around. Each checks that no gateway
/// ever shows less than any client has seen or written before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_under_a_grant_never_miss_a_change() {
    let service = Service::start().await;
    let gateways = [
        service.mount(options()).await,
        service.mount(options()).await,
        service.mount(options()).await,
    ];
    let cred = Cred::root();
    let ino = gateways[0]
        .create(&cred, ROOT, b"log", New::File, 0o644)
        .await
        .unwrap()
        .ino;
    let seen = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for fs in gateways.iter().cycle().take(6) {
        let (fs, seen, stop) = (fs.clone(), seen.clone(), stop.clone());
        readers.push(tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let least = seen.load(Ordering::SeqCst);
                let size = fs.getattr(ino).await.unwrap().size;
                assert!(size >= least, "read {size} after {least}");
                seen.fetch_max(size, Ordering::SeqCst);
            }
        }));
    }
    let mut size = 0;
    for round in 0..18 {
        // Long enough for grants, then a burst from one gateway.
        tokio::time::sleep(Duration::from_millis(70)).await;
        for _ in 0..12 {
            write(&gateways[round % 3], ino, None, vec![7; 10])
                .await
                .unwrap();
            size += 10;
            seen.fetch_max(size, Ordering::SeqCst);
        }
    }
    stop.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    for fs in &gateways {
        let granted = fs.volume.stats.granted.load(Ordering::Relaxed);
        assert!(granted > 0, "the grant was never used");
    }
}

/// A read finds that the journal went on in a new epoch, while a write through
/// the same gateway already moves the replica there.
#[tokio::test(flavor = "multi_thread")]
async fn reads_miss_nothing_when_a_write_enters_the_next_epoch_first() {
    let service = Service::start().await;
    let without_grants = || Options {
        grant: GrantOptions {
            term: Duration::ZERO,
            ..GrantOptions::default()
        },
        ..options()
    };
    let near = service.mount(without_grants()).await;
    let far = service.mount(without_grants()).await;
    let cred = Cred::root();
    let mut inodes = Vec::new();
    for name in [b"log", b"own"] {
        let file = near.create(&cred, ROOT, name, New::File, 0o644).await;
        inodes.push(file.unwrap().ino);
    }
    let own = near.open(&cred, inodes[1], libc::O_RDWR).await.unwrap();
    near.volume.refresh().await.unwrap();
    let (epoch, _) = near.volume.position();
    let mut size = 0;
    let mut entered = false;
    while !entered {
        // The last of these writes is in the next epoch.
        entered = far.volume.position().0 > epoch;
        write(&far, inodes[0], None, vec![7; 10]).await.unwrap();
        size += 10;
    }
    assert_eq!(near.volume.position().0, epoch, "the replica is not behind");

    let object = |epoch: u64| format!("{epoch:016x}");
    let read = service.faults.hold(&object(epoch));
    let reader = tokio::spawn({
        let (near, ino) = (near.clone(), inodes[0]);
        async move { near.getattr(ino).await.unwrap().size }
    });
    service.faults.holding(0).await;
    let catch_up = service.faults.hold(&object(epoch + 1));
    let writer = tokio::spawn(async move { own.write(None, vec![1].into(), None, false).await });
    service.faults.holding(0).await;
    let behind = near.cached_attr(inodes[0]).unwrap().size;
    assert!(near.volume.position().0 > epoch && behind < size);
    read.add_permits(1);
    let seen = reader.await.unwrap();
    catch_up.add_permits(1);
    writer.await.unwrap().unwrap();
    assert_eq!(seen, size, "the read missed a change");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_gateway_with_a_grant_delays_others_only_briefly() {
    let service = Service::start().await;
    let (dead, live) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let cred = Cred::root();
    tokio::time::sleep(Duration::from_millis(60)).await;
    while dead.volume.stats.granted.load(Ordering::Relaxed) == 0 {
        dead.getattr(ROOT).await.unwrap();
    }
    // The dead gateway never leaves, renews or probes again.
    drop(dead);
    let started = Instant::now();
    let commits = || live.volume.stats.batches.load(Ordering::Relaxed);
    let before = commits();
    live.create(&cred, ROOT, b"a", New::File, 0o644)
        .await
        .unwrap();
    let first = started.elapsed();
    assert!(first >= Duration::from_millis(25), "{first:?}");
    assert!(first < Duration::from_secs(2), "{first:?}");
    assert_eq!(commits() - before, 2, "a revocation and the change");
    let before = commits();
    live.create(&cred, ROOT, b"b", New::File, 0o644)
        .await
        .unwrap();
    assert_eq!(commits() - before, 1, "the grant is gone");
}

#[tokio::test]
async fn a_new_grant_lasts_until_it_is_idle() {
    let service = Service::start().await;
    let fs = service.mount(options()).await;
    // Longer than an unused grant lasts.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let before = fs.volume.revision();
    for _ in 0..50 {
        fs.getattr(ROOT).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(fs.volume.stats.granted.load(Ordering::Relaxed) > 40);
    assert_eq!(fs.volume.revision(), before + 1, "it was given up early");
}

/// An append whose reply never comes can land long after it was given up.
/// Until the journal has moved past it, a grant must not vouch for a replica.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_with_an_unknown_outcome_suspends_the_grant() {
    let service = Service::start().await;
    let fs = service
        .mount(Options {
            deadline: Duration::from_millis(600),
            ..options()
        })
        .await;
    let other = service
        .mount(Options {
            grant: GrantOptions {
                term: Duration::ZERO,
                ..GrantOptions::default()
            },
            ..options()
        })
        .await;
    let cred = Cred::root();
    let file = fs.create(&cred, ROOT, b"file", New::File, 0o644).await;
    let file = file.unwrap().ino;
    let granted = || fs.volume.stats.granted.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(60)).await;
    while granted() == 0 {
        fs.getattr(ROOT).await.unwrap();
    }
    service.faults.delay_appends.store(true, Ordering::SeqCst);
    let made = fs.create(&cred, ROOT, b"a", New::Dir, 0o755).await;
    assert_eq!(made.err(), Some(Errno(libc::EIO)));
    // Reads of other files still work, and keep the replica confirmed.
    assert_eq!(fs.getattr(ROOT).await.unwrap().nlink, 2);
    service.faults.delay_appends.store(false, Ordering::SeqCst);
    while other.getattr(ROOT).await.unwrap().nlink == 2 {
        fs.getattr(file).await.unwrap();
    }
    assert_eq!(fs.getattr(ROOT).await.unwrap().nlink, 3);
    let before = granted();
    while granted() == before {
        fs.getattr(ROOT).await.unwrap();
    }
}

#[tokio::test]
async fn files_with_only_the_tag_of_macos_are_not_stored() {
    let service = Service::start().await;
    let options = || Options {
        keep_tags: false,
        ..options()
    };
    let (fs, other) = (
        service.mount(options()).await,
        service.mount(options()).await,
    );
    let root = Cred::root();
    let new = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL;
    let open = async |name: &[u8]| fs.open_new(&root, ROOT, name, new, 0o600).await;
    let names = async |fs: &Fs| {
        let entries = fs.list(ROOT).await.unwrap();
        let names = entries[2..].iter().map(|entry| entry.name.clone());
        names.collect::<BTreeSet<_>>()
    };
    let expect =
        |names: &[&str]| BTreeSet::from_iter(names.iter().map(|name| name.as_bytes().to_vec()));
    // An AppleDouble header, a Finder information entry and one attribute.
    let tagged = |name: &[u8]| {
        let mut file = vec![0; 4096];
        file[..8].copy_from_slice(&[0, 5, 0x16, 7, 0, 2, 0, 0]);
        file[25] = 1;
        file[29] = 9;
        file[33] = 50;
        file[36..38].copy_from_slice(&3760u16.to_be_bytes());
        file[84..88].copy_from_slice(b"ATTR");
        file[119] = 1;
        file[130] = name.len() as u8;
        file[131..131 + name.len()].copy_from_slice(name);
        file
    };
    let (ours, users) = (tagged(b"com.apple.provenance\0"), tagged(b"user.tag\0"));

    // Without a file that it describes, a name like this is an ordinary one.
    drop(open(b"._alone").await.unwrap());
    assert_eq!(names(&other).await, expect(&["._alone"]));
    fs.unlink(&root, ROOT, b"._alone", false).await.unwrap();

    drop(open(b"a").await.unwrap());
    let tag = open(b"._a").await.unwrap();
    assert_eq!(open(b"._a").await.err(), Some(Errno(libc::EEXIST)));
    tag.write(Some(0), ours.clone().into(), None, false)
        .await
        .unwrap();
    tag.sync().await.unwrap();
    assert_eq!(tag.read(0, 8192).await.unwrap(), ours);
    let found = fs.lookup(&root, ROOT, b"._a").await.unwrap();
    assert_eq!((found.ino, found.size), (tag.ino, 4096));
    assert_eq!(names(&fs).await, expect(&["a"]));
    let missing = other.lookup(&root, ROOT, b"._a").await;
    assert_eq!(missing.err(), Some(Errno(libc::ENOENT)));

    // Another attribute moves the whole file to the volume.
    tag.write(Some(0), users.clone().into(), None, false)
        .await
        .unwrap();
    tag.write(Some(4096), "value".into(), None, false)
        .await
        .unwrap();
    let whole = [&users[..], b"value"].concat();
    assert_eq!(names(&other).await, expect(&["._a", "a"]));
    let found = other.lookup(&root, ROOT, b"._a").await.unwrap();
    assert_eq!((found.size, found.mode), (4101, 0o600));
    assert_eq!(other.read(found.ino, 0, 8192, None).await.unwrap(), whole);
    assert_eq!(tag.read(0, 8192).await.unwrap(), whole);
    assert_eq!(fs.getattr(tag.ino).await.unwrap().ino, tag.ino);

    // Files follow the one that they describe, as macOS asks for.
    drop(open(b"b").await.unwrap());
    drop(open(b"._b").await.unwrap());
    fs.rename(&root, (ROOT, b"b"), (ROOT, b"a"), false)
        .await
        .unwrap();
    fs.rename(&root, (ROOT, b"._b"), (ROOT, b"._a"), false)
        .await
        .unwrap();
    assert_eq!(names(&other).await, expect(&["a"]));
    // The tag of a renamed file first comes under its old name.
    drop(open(b"._b").await.unwrap());
    assert_eq!(names(&other).await, expect(&["a"]));
    fs.rename(&root, (ROOT, b"._b"), (ROOT, b"._a"), false)
        .await
        .unwrap();
    drop(open(b"._a").await.unwrap());
    fs.unlink(&root, ROOT, b"._a", false).await.unwrap();
    let missing = fs.lookup(&root, ROOT, b"._a").await;
    assert_eq!(missing.err(), Some(Errno(libc::ENOENT)));
    // One left behind does not describe the next file of that name.
    drop(open(b"._a").await.unwrap());
    fs.unlink(&root, ROOT, b"a", false).await.unwrap();
    let missing = fs.lookup(&root, ROOT, b"._a").await;
    assert_eq!(missing.err(), Some(Errno(libc::ENOENT)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn tagged_files_of_many_programs_do_not_block_commits() {
    let service = Service::start().await;
    let options = Options {
        keep_tags: false,
        ..options()
    };
    let fs = service.mount(options).await;
    let programs = (0..8).map(|program| {
        let fs = fs.clone();
        tokio::spawn(async move {
            let (root, new) = (Cred::root(), libc::O_RDWR | libc::O_CREAT);
            for step in 0..100 {
                let (old, name) = (format!("{program}"), format!("{program}-{step}"));
                let (tag, last) = (format!("._{old}"), format!("._{name}"));
                for file in [&old, &tag] {
                    let file = fs.open_new(&root, ROOT, file.as_bytes(), new, 0o600).await;
                    file.unwrap().sync().await.unwrap();
                }
                // A commit of another program often waits for these to end.
                for _ in 0..200 {
                    fs.lookup(&root, ROOT, tag.as_bytes()).await.unwrap();
                }
                for (from, to) in [(&old, &name), (&tag, &last)] {
                    let (from, to) = ((ROOT, from.as_bytes()), (ROOT, to.as_bytes()));
                    fs.rename(&root, from, to, false).await.unwrap();
                }
            }
        })
    });
    let programs = programs.collect::<Vec<_>>();
    // Blocked threads would also keep the timers of the runtime from running.
    let (done, finished) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let late = std::sync::mpsc::RecvTimeoutError::Timeout;
        if finished.recv_timeout(Duration::from_secs(60)) == Err(late) {
            eprintln!("programs that create files block each other");
            std::process::abort();
        }
    });
    for program in programs {
        program.await.unwrap();
    }
    drop(done);
    assert_eq!(fs.list(ROOT).await.unwrap().len(), 802);
}
