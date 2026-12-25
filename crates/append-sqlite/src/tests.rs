use crate::{
    branch, create, delete, info, journal::BLOCK, maintain, register, upkeep::exists,
    volume::Volume, AppendClient, At, Conflict, Gone, Options,
};
use append_proxy::{router_with_retirement, AppendService, Config};
use object_store::memory::InMemory;
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::{
    collections::BTreeMap,
    ffi::CStr,
    future::IntoFuture,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};
use tokio::runtime::Runtime;

fn service(allow_retire: bool) -> (Runtime, AppendClient) {
    let runtime = Runtime::new().unwrap();
    let service = AppendService::new(Arc::new(InMemory::new()), Config::default()).unwrap();
    let app = router_with_retirement(Arc::new(service), None, 64, allow_retire);
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    runtime.spawn(axum::serve(listener, app).into_future());
    let client = AppendClient::builder(endpoint.parse().unwrap()).allow_http(true);
    (runtime, client.build().unwrap())
}

struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % n
    }
}

/// What a volume must contain.
#[derive(Clone, Default)]
struct Model {
    committed: Vec<u8>,
    history: Vec<(u64, Vec<u8>)>,
    deleted: bool,
}

async fn contents(volume: &mut Volume) -> Vec<u8> {
    let mut bytes = vec![7; volume.size() as usize];
    volume.read_at(0, &mut bytes).await.unwrap();
    bytes
}

/// Random work on a family of volumes and their branches, against plain vectors.
async fn family(client: &AppendClient, seed: u64, steps: usize) {
    const SIZE: usize = 1 << 20;
    let mut random = Random(seed);
    let mut models: BTreeMap<String, Model> = BTreeMap::new();
    let mut name = "v".to_owned();
    create(client, &name).await.unwrap();
    models.insert(name.clone(), Model::default());
    let mut volume = Volume::open(client, &name, 1 << 18).await.unwrap();
    let mut now = Vec::new();
    let (mut removed, mut moved, mut late) = (0, 0, 0);
    for step in 0..steps {
        let model = models.get_mut(&name).unwrap();
        match random.below(100) {
            0..50 => {
                let offset = random.below(SIZE);
                let limit = if random.below(15) == 0 { 700_000 } else { 9000 };
                let bytes = vec![random.below(255) as u8 + 1; 1 + random.below(limit)];
                volume.write_at(offset as u64, &bytes).await.unwrap();
                now.resize(now.len().max(offset + bytes.len()), 0);
                now[offset..offset + bytes.len()].copy_from_slice(&bytes);
            }
            50..53 => {
                let size = random.below(SIZE);
                volume.set_size(size as u64).await.unwrap();
                now.resize(size, 0);
            }
            53..80 => {
                volume.commit().await.unwrap();
                model.committed.clone_from(&now);
                if random.below(10) == 0 {
                    model.history.push((volume.state.seq, now.clone()));
                }
            }
            80..83 => {
                volume = Volume::open(client, &name, 1 << 18).await.unwrap();
                now.clone_from(&model.committed);
            }
            83 => {
                volume.refresh().await.unwrap();
                now.clone_from(&model.committed);
            }
            84..88 => {
                // Of any volume, while this one stays open with changes in memory.
                let i = random.below(models.len());
                let (name, model) = models.iter().nth(i).unwrap();
                if !model.deleted {
                    let report = maintain(client, name, Duration::ZERO).await.unwrap();
                    removed += report.removed;
                    moved += report.moved;
                }
            }
            88..90 => {
                let i = random.below(models.len());
                let from = models.keys().nth(i).unwrap().clone();
                let source = models[&from].clone();
                let new = format!("b{step}");
                let pick = random.below(source.history.len() + 1);
                let (at, expected) = match source.history.get(pick) {
                    Some((seq, bytes)) => (At::Commit(*seq), bytes.clone()),
                    None => (At::Latest, source.committed.clone()),
                };
                match branch(client, &from, &new, at).await {
                    Ok(_) => {}
                    Err(_) if source.deleted => continue,
                    Err(error) => {
                        assert!(
                            error.is::<Gone>() && pick < source.history.len(),
                            "{error:#}"
                        );
                        late += 1;
                        continue;
                    }
                }
                let model = Model {
                    committed: expected.clone(),
                    ..Model::default()
                };
                models.insert(new.clone(), model);
                if random.below(2) == 0 {
                    volume = Volume::open(client, &new, 1 << 18).await.unwrap();
                    (name, now) = (new, expected);
                }
            }
            90 if step % 3 == 0 => {
                let i = random.below(models.len());
                let (victim, model) = models.iter_mut().nth(i).unwrap();
                if *victim != name && !model.deleted {
                    delete(client, victim).await.unwrap();
                    model.deleted = true;
                }
            }
            91..94 => {
                let i = random.below(models.len());
                let (name, model) = models.iter().nth(i).unwrap();
                match Volume::open(client, name, 0).await {
                    Ok(mut other) => {
                        assert!(
                            contents(&mut other).await == model.committed,
                            "{name} at {step}"
                        );
                    }
                    Err(error) => assert!(model.deleted, "{name}: {error:#}"),
                }
            }
            _ => {
                let offset = random.below(SIZE);
                let mut bytes = vec![9; 1 + random.below(200_000)];
                volume.read_at(offset as u64, &mut bytes).await.unwrap();
                let expected = (offset..offset + bytes.len()).map(|i| *now.get(i).unwrap_or(&0));
                assert!(
                    expected.eq(bytes.iter().copied()),
                    "wrong bytes at step {step}"
                );
            }
        }
        assert_eq!(volume.size(), now.len() as u64, "size at step {step}");
    }
    for (name, model) in models.iter().filter(|(_, model)| !model.deleted) {
        let mut volume = Volume::open(client, name, 0).await.unwrap();
        assert!(
            contents(&mut volume).await == model.committed,
            "{name} at the end"
        );
    }
    assert!(
        models.len() > 5 && removed > 100 && moved > 0 && late > 0,
        "too little happened"
    );
}

#[test]
fn volumes_match_a_model() {
    for seed in 1..4 {
        let (runtime, client) = service(true);
        runtime.block_on(family(&client, seed, 3000));
    }
}

#[test]
fn maintenance_does_not_disturb_writers_or_branches() {
    let (runtime, client) = service(true);
    runtime.block_on(create(&client, "v")).unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let upkeep = scope.spawn(|| {
            let mut removed = 0;
            while !done.load(Ordering::SeqCst) {
                let report = runtime
                    .block_on(maintain(&client, "v", Duration::ZERO))
                    .unwrap();
                removed += report.removed;
            }
            removed
        });
        let brancher = scope.spawn(|| {
            let mut made = Vec::new();
            for i in 0.. {
                if done.load(Ordering::SeqCst) {
                    break;
                }
                let name = format!("b{i}");
                match runtime.block_on(branch(&client, "v", &name, At::Latest)) {
                    Ok(_) => made.push(name),
                    Err(error) => assert!(error.is::<Gone>(), "{error:#}"),
                }
            }
            made
        });
        runtime.block_on(async {
            let mut volume = Volume::open(&client, "v", 1 << 18).await.unwrap();
            for i in 1..=2000u32 {
                // All blocks of a commit carry its number.
                for block in [0, i % 97, i % 61 + 100, i % 31 + 200] {
                    let bytes = i.to_le_bytes().repeat(BLOCK / 4);
                    volume
                        .write_at(u64::from(block) * BLOCK as u64, &bytes)
                        .await
                        .unwrap();
                }
                volume
                    .commit()
                    .await
                    .expect("maintenance must not refuse a commit");
            }
        });
        done.store(true, Ordering::SeqCst);
        let made = brancher.join().unwrap();
        assert!(upkeep.join().unwrap() > 0);
        assert!(made.len() > 3, "only {} branches", made.len());
        runtime.block_on(async {
            for name in made {
                let mut volume = Volume::open(&client, &name, 1 << 18).await.unwrap();
                let bytes = contents(&mut volume).await;
                let number = |block: u32| {
                    let at = block as usize * BLOCK;
                    let bytes = bytes.get(at..at + 4).map(|b| b.try_into().unwrap());
                    bytes.map_or(0, u32::from_le_bytes)
                };
                let i = number(0);
                for block in [i % 97, i % 61 + 100, i % 31 + 200] {
                    assert!(
                        i == 0 || number(block) == i,
                        "{name} has a part of commit {i}"
                    );
                }
            }
        });
    });
}

fn connect(vfs: &str, name: &str) -> rusqlite::Result<Connection> {
    Connection::open_with_flags_and_vfs(name, OpenFlags::default(), vfs)
}

fn database(vfs: &CStr, options: Options) -> (Runtime, AppendClient) {
    let (runtime, client) = service(true);
    register(vfs, runtime.handle().clone(), client.clone(), options).unwrap();
    (runtime, client)
}

/// Transfers between accounts from several connections, each with its own state.
#[test]
fn transactions_are_serializable() {
    let (runtime, client) = database(c"bank", Options::default());
    connect("bank", "bank")
        .unwrap()
        .execute_batch(
            "CREATE TABLE account(id INTEGER PRIMARY KEY, amount INTEGER, note BLOB);
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 199)
             INSERT INTO account SELECT i, 100, randomblob(500) FROM n;
             CREATE TABLE done(id INTEGER PRIMARY KEY, worker INTEGER);",
        )
        .unwrap();
    let conflicts = AtomicU64::new(0);
    let transfer = |db: &mut Connection, random: &mut Random, worker: u64| {
        let (from, to) = (random.below(200) as i64, random.below(200) as i64);
        let tx = db.transaction()?;
        let have: i64 = tx.query_row("SELECT amount FROM account WHERE id = ?1", [from], |r| {
            r.get(0)
        })?;
        let amount = (random.below(50) as i64).min(have);
        let change =
            "UPDATE account SET amount = amount + ?2, note = randomblob(600) WHERE id = ?1";
        tx.execute(change, [from, -amount])?;
        tx.execute(change, [to, amount])?;
        tx.execute("INSERT INTO done(worker) VALUES (?1)", [worker as i64])?;
        if random.below(10) == 0 {
            return tx.rollback().map(|()| false);
        }
        tx.commit().map(|()| true)
    };
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|worker| {
                let (transfer, conflicts) = (&transfer, &conflicts);
                scope.spawn(move || {
                    let mut db = connect("bank", "bank").unwrap();
                    // Each must work, whatever SQLite does with its journal.
                    let modes = ["DELETE", "MEMORY", "PERSIST", "WAL"];
                    let mode = format!("PRAGMA journal_mode={}", modes[worker as usize]);
                    db.query_row(&mode, [], |_| Ok(())).unwrap();
                    if worker == 1 {
                        // Write changed pages before the end of a transaction.
                        db.execute_batch("PRAGMA cache_size=2; PRAGMA synchronous=OFF")
                            .unwrap();
                    }
                    let mut random = Random(worker + 1);
                    let mut finished = 0;
                    while finished < 60 {
                        match transfer(&mut db, &mut random, worker) {
                            Ok(true) => finished += 1,
                            Ok(false) => {}
                            Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                                conflicts.fetch_add(1, Ordering::Relaxed);
                                thread::sleep(Duration::from_millis(random.below(10) as u64));
                            }
                            Err(error) => panic!("{error}"),
                        }
                        let sum = "SELECT sum(amount) FROM account";
                        let total: i64 = db.query_row(sum, [], |r| r.get(0)).unwrap();
                        assert_eq!(total, 20_000, "a reader saw part of a transaction");
                    }
                })
            })
            .collect();
        scope.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                // Long enough for every transaction here.
                let keep = Duration::from_secs(2);
                runtime.block_on(maintain(&client, "bank", keep)).unwrap();
                thread::sleep(Duration::from_millis(50));
            }
        });
        let results: Vec<_> = workers.into_iter().map(|w| w.join()).collect();
        done.store(true, Ordering::SeqCst);
        for result in results {
            result.unwrap();
        }
    });
    let db = connect("bank", "bank").unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM done", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        count, 240,
        "a confirmed transaction is missing or stored twice"
    );
    let check: String = db
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    assert!(
        conflicts.load(Ordering::Relaxed) > 0,
        "the workers never overlapped"
    );
}

#[test]
fn undoing_written_pages_never_conflicts() {
    let (runtime, client) = database(c"spill", Options::default());
    let mut db = connect("spill", "spill").unwrap();
    let other = connect("spill", "spill").unwrap();
    db.execute_batch("PRAGMA cache_size=2; CREATE TABLE t(id INTEGER PRIMARY KEY, x BLOB);")
        .unwrap();
    db.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<500) INSERT INTO t SELECT i, zeroblob(1000) FROM n").unwrap();
    // Rolling back does not restore the contents of free pages.
    db.execute_batch("CREATE TABLE u AS SELECT randomblob(1000) FROM t; DROP TABLE u;")
        .unwrap();
    let commits = || {
        runtime
            .block_on(crate::info(&client, "spill"))
            .unwrap()
            .position
    };
    let before = commits();
    let tx = db.transaction().unwrap();
    tx.execute("UPDATE t SET x = randomblob(1200)", []).unwrap();
    tx.rollback().unwrap();
    assert_eq!(commits(), before);
    for round in 0..3 {
        let tx = db.transaction().unwrap();
        tx.execute("UPDATE t SET x = randomblob(1200)", []).unwrap();
        other
            .execute("INSERT INTO t(x) VALUES ('other')", [])
            .unwrap();
        if round == 1 {
            let error = tx.commit().unwrap_err();
            assert_eq!(
                error.sqlite_error().unwrap().extended_code,
                rusqlite::ffi::SQLITE_BUSY_SNAPSHOT
            );
        } else {
            tx.rollback().unwrap();
        }
        let changed = "SELECT count(*) FROM t WHERE x != 'other' AND x != zeroblob(1000)";
        assert_eq!(
            db.query_row(changed, [], |r| r.get::<_, i64>(0)).unwrap(),
            0
        );
        let others = "SELECT count(*) FROM t WHERE x = 'other'";
        assert_eq!(
            db.query_row(others, [], |r| r.get::<_, i64>(0)).unwrap(),
            round + 1
        );
    }
}

#[test]
fn a_transaction_keeps_its_state() {
    let (_runtime, _client) = database(c"snapshot", Options::default());
    let mut db = connect("snapshot", "s").unwrap();
    db.execute_batch("CREATE TABLE t(x)").unwrap();
    let other = connect("snapshot", "s").unwrap();
    let count = |db: &Connection| -> i64 {
        db.query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap()
    };
    let tx = db.transaction().unwrap();
    assert_eq!(count(&tx), 0);
    other.execute("INSERT INTO t VALUES (1)", []).unwrap();
    assert_eq!((count(&tx), count(&other)), (0, 1));
    drop(tx);
    assert_eq!(count(&db), 1);
}

#[test]
fn unsafe_modes_are_refused() {
    let (_runtime, _client) = database(c"modes", Options::default());
    let db = connect("modes", "m").unwrap();
    assert!(db.execute_batch("PRAGMA locking_mode = EXCLUSIVE").is_err());
    assert!(db.execute_batch("PRAGMA journal_mode = OFF").is_err());
    let mode: String = db
        .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[test]
fn a_connection_maintains_what_it_writes() {
    let options = Options {
        keep: Some(Duration::ZERO),
        ..Options::default()
    };
    let (runtime, client) = database(c"auto", options);
    let mut db = connect("auto", "a").unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, x)")
        .unwrap();
    for i in 0..6000 {
        db.execute(
            "INSERT OR REPLACE INTO t VALUES (?1, randomblob(3000))",
            [i % 50],
        )
        .unwrap();
        if i % 1500 == 0 {
            db = connect("auto", "a").unwrap();
        }
    }
    drop(db);
    let info = runtime.block_on(info(&client, "a")).unwrap();
    assert!(info.floor > 3000, "{info:?}");
    // Six thousand commits wrote more than 24 MB.
    assert!(info.stored < 14_000_000, "{info:?}");
}

#[test]
fn a_service_without_removal_still_works() {
    let (runtime, client) = service(false);
    runtime.block_on(async {
        create(&client, "v").await.unwrap();
        let mut volume = Volume::open(&client, "v", 0).await.unwrap();
        for i in 0..200u8 {
            volume
                .write_at(u64::from(i) * 5000, &[i; 5000])
                .await
                .unwrap();
            volume.commit().await.unwrap();
        }
        let expected = contents(&mut volume).await;
        for _ in 0..2 {
            let report = maintain(&client, "v", Duration::ZERO).await.unwrap();
            assert!(report.unsupported && report.removed == 0);
        }
        branch(&client, "v", "old", At::Commit(1)).await.unwrap();
        let mut volume = Volume::open(&client, "v", 0).await.unwrap();
        assert!(contents(&mut volume).await == expected);
        let mut old = Volume::open(&client, "old", 0).await.unwrap();
        assert!(contents(&mut old).await == [0; 5000]);
    });
}

#[test]
fn only_one_of_two_overlapping_commits_succeeds() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "v").await.unwrap();
        assert!(create(&client, "v").await.is_err());
        let mut volumes = [
            Volume::open(&client, "v", 0).await.unwrap(),
            Volume::open(&client, "v", 0).await.unwrap(),
        ];
        for (i, volume) in volumes.iter_mut().enumerate() {
            volume.write_at(0, &[i as u8 + 1; 300_000]).await.unwrap();
        }
        volumes[1].commit().await.unwrap();
        let error = volumes[0].commit().await.unwrap_err();
        assert!(error.is::<Conflict>());
        volumes[0].refresh().await.unwrap();
        assert!(contents(&mut volumes[0]).await == [2; 300_000]);
        delete(&client, "v").await.unwrap();
        assert!(volumes[0].refresh().await.is_err());
        volumes[1].write_at(0, &[5; BLOCK]).await.unwrap();
        assert!(volumes[1].commit().await.is_err());
        assert!(Volume::open(&client, "v", 0).await.is_err());
        assert!(exists(&client, "v").await.unwrap());
    });
}
