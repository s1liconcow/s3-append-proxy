use crate::{
    branch, create, delete,
    hub::{Hub, Outcome},
    info,
    journal::{Lease, BLOCK},
    maintain, register,
    upkeep::exists,
    view::View,
    AppendClient, At, Coordination, Coordinator, Gone, Options,
};
use append_proxy::{router_with_retirement, AppendService, Config};
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
    ObjectStore,
};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::{
    collections::{BTreeMap, HashMap},
    ffi::{CStr, CString},
    future::IntoFuture,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    runtime::Runtime,
};

fn service(allow_retire: bool) -> (Runtime, AppendClient) {
    service_on(Arc::new(InMemory::new()), allow_retire)
}

/// The requests of this one take as long as in a remote bucket.
fn slow_service(get: u64, put: u64) -> (Runtime, AppendClient) {
    let config = ThrottleConfig {
        wait_get_per_call: Duration::from_millis(get),
        wait_put_per_call: Duration::from_millis(put),
        ..ThrottleConfig::default()
    };
    service_on(Arc::new(ThrottledStore::new(InMemory::new(), config)), true)
}

fn service_on(store: Arc<dyn ObjectStore>, allow_retire: bool) -> (Runtime, AppendClient) {
    let runtime = Runtime::new().unwrap();
    let service = AppendService::new(store, Config::default()).unwrap();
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

/// One connection, without SQLite.
struct Volume {
    hub: Arc<Hub>,
    view: View,
}

impl Volume {
    async fn open(client: &AppendClient, name: &str, cache: usize) -> anyhow::Result<Self> {
        let options = Options {
            cache,
            keep: None,
            coordination: Coordination::Standalone,
            ..Options::default()
        };
        let hub = Hub::open(client, name, &options).await?.expect("it exists");
        let view = View::new(hub.snapshot());
        Ok(Self { hub, view })
    }

    fn size(&self) -> u64 {
        self.view.size()
    }

    async fn set_size(&mut self, size: u64) -> anyhow::Result<()> {
        self.view.set_size(&self.hub.store, size).await
    }

    async fn read_at(&mut self, offset: u64, output: &mut [u8]) -> anyhow::Result<()> {
        self.view.note(offset, output.len());
        self.view.read_at(&self.hub.store, offset, output).await
    }

    async fn write_at(&mut self, offset: u64, bytes: &[u8]) -> anyhow::Result<()> {
        self.view.write_at(&self.hub.store, offset, bytes).await
    }

    async fn refresh(&mut self) -> anyhow::Result<()> {
        self.hub.sync(Instant::now()).await?;
        self.view.reads.clear();
        self.view.reset(self.hub.snapshot());
        Ok(())
    }

    /// Returns whether it was stored. Then moves to the latest state.
    async fn commit(&mut self) -> anyhow::Result<bool> {
        let Some(txn) = self.view.txn(&self.hub.store).await? else {
            return Ok(true);
        };
        let stored = match self.hub.commit(txn, None).await {
            Outcome::Stored { .. } => true,
            Outcome::Conflict => false,
            other => anyhow::bail!("{other:?}"),
        };
        self.refresh().await?;
        Ok(stored)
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
                assert!(volume.commit().await.unwrap());
                model.committed.clone_from(&now);
                if random.below(10) == 0 {
                    model
                        .history
                        .push((volume.view.snapshot.state.seq, now.clone()));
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
    thread::scope(|scope| {
        for seed in 1..4 {
            scope.spawn(move || {
                let (runtime, client) = service(true);
                runtime.block_on(family(&client, seed, 3000));
            });
        }
    });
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
                let stored = volume.commit().await.unwrap();
                assert!(stored, "maintenance must not refuse a commit");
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
            assert!(volume.commit().await.unwrap());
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
        assert!(volumes[1].commit().await.unwrap());
        assert!(!volumes[0].commit().await.unwrap());
        assert!(contents(&mut volumes[0]).await == [2; 300_000]);
        delete(&client, "v").await.unwrap();
        assert!(volumes[0].refresh().await.is_err());
        volumes[1].write_at(0, &[5; BLOCK]).await.unwrap();
        assert!(!volumes[1].commit().await.unwrap_or(false));
        assert!(Volume::open(&client, "v", 0).await.is_err());
        assert!(exists(&client, "v").await.unwrap());
    });
}

/// Make a VFS with its own state, as another process would have.
fn process(runtime: &Runtime, client: &AppendClient, name: &str, options: &Options) {
    let name = CString::new(name).unwrap();
    let handle = runtime.handle().clone();
    register(&name, handle, client.clone(), options.clone()).unwrap();
}

fn number(db: &Connection, query: &str) -> i64 {
    db.query_row(query, [], |row| row.get(0)).unwrap()
}

fn busy(error: &rusqlite::Error) -> bool {
    error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
}

/// Run a transaction until it gets through. Returns how often it was refused.
fn persist<T>(
    db: &mut Connection,
    work: impl Fn(&rusqlite::Transaction) -> rusqlite::Result<T>,
) -> (T, u64) {
    let mut refused = 0;
    loop {
        let result = db.transaction().and_then(|tx| {
            let result = work(&tx)?;
            tx.commit()?;
            Ok(result)
        });
        match result {
            Ok(result) => return (result, refused),
            Err(error) if busy(&error) => refused += 1,
            Err(error) => panic!("{error}"),
        }
    }
}

struct Leader {
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    stop: tokio::sync::oneshot::Sender<()>,
}

/// Coordinate a database from a runtime of its own, which can be stopped like a process.
fn lead(client: &AppendClient, name: &'static str, lease: u64) -> (Runtime, Leader) {
    let runtime = Runtime::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0");
    let listener = runtime.block_on(listener).unwrap();
    let coordinator = Coordinator {
        url: format!("http://{}", listener.local_addr().unwrap()),
        lease: Duration::from_millis(lease),
        token: None,
        options: Options::default(),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let own = client.at(client.endpoint().clone(), true).unwrap();
    let task = runtime.spawn(async move {
        let names = [name.to_owned()];
        let stopped = async { drop(stopped.await) };
        coordinator.run(own, &names, listener, stopped).await
    });
    let url = |runtime: &Runtime| runtime.block_on(info(client, name)).unwrap().coordinator;
    let started = Instant::now();
    while url(&runtime).is_none() {
        assert!(!task.is_finished() && started.elapsed() < Duration::from_secs(20));
        thread::sleep(Duration::from_millis(10));
    }
    (runtime, Leader { task, stop })
}

/// Random transactions that read and change rows in pages of their own. Each row names
/// the transaction that wrote it last, which gives the order in which they must have run.
fn check_history(vfs: &[&str], name: &str, workers: u64, rounds: u64, during: impl FnOnce()) {
    const ROWS: usize = 24;
    let db = connect(vfs[0], name).unwrap();
    db.execute_batch("CREATE TABLE r(id INTEGER PRIMARY KEY, txn INTEGER, pad BLOB)")
        .unwrap();
    for id in 0..ROWS as i64 {
        db.execute("INSERT INTO r VALUES (?1, 0, zeroblob(3000))", [id])
            .unwrap();
    }
    // What each transaction read, by its number, and which of these rows it wrote.
    type Record = (i64, Vec<(i64, i64)>, Vec<i64>);
    let run = |worker: u64| -> Vec<Record> {
        let mut db = connect(vfs[worker as usize % vfs.len()], name).unwrap();
        let mut random = Random(worker + 77);
        let mut done = Vec::new();
        for round in 0..rounds {
            if vfs.len() as u64 >= workers && round % 20 == 19 {
                // Whoever coordinates stops with its last connection.
                drop(std::mem::replace(
                    &mut db,
                    Connection::open_in_memory().unwrap(),
                ));
                db = connect(vfs[worker as usize], name).unwrap();
            }
            let txn = (worker * 1_000_000 + round + 1) as i64;
            let rows: Vec<i64> = (0..1 + random.below(3))
                .map(|_| random.below(ROWS) as i64)
                .collect();
            let count = random.below(rows.len() + 1);
            let work = |tx: &rusqlite::Transaction| {
                let mut seen = Vec::new();
                for &id in &rows {
                    let get = "SELECT txn FROM r WHERE id = ?1";
                    seen.push((id, tx.query_row(get, [id], |row| row.get(0))?));
                }
                for id in &rows[..count] {
                    tx.execute("UPDATE r SET txn = ?2 WHERE id = ?1", [*id, txn])?;
                }
                Ok(seen)
            };
            let (seen, _) = persist(&mut db, work);
            done.push((txn, seen, rows[..count].to_vec()));
        }
        done
    };
    let done: Vec<Record> = thread::scope(|scope| {
        let run = &run;
        let workers: Vec<_> = (0..workers).map(|i| scope.spawn(move || run(i))).collect();
        during();
        let done = workers.into_iter().map(|worker| worker.join().unwrap());
        done.flatten().collect()
    });
    // The writer that replaced each version. There must be only one.
    let mut next = HashMap::new();
    for (txn, seen, wrote) in &done {
        for (row, version) in seen.iter().filter(|(row, _)| wrote.contains(row)) {
            let old = next.insert((*row, *version), *txn);
            assert!(old.is_none_or(|old| old == *txn), "a change was lost");
        }
    }
    let mut last = 0;
    for id in 0..ROWS as i64 {
        let mut version = 0;
        while let Some(&txn) = next.get(&(id, version)) {
            (version, last) = (txn, last + 1);
        }
        let stored = number(&db, &format!("SELECT txn FROM r WHERE id = {id}"));
        assert_eq!(
            stored, version,
            "row {id} does not end with its last change"
        );
    }
    assert_eq!(
        last,
        next.len(),
        "a change was made to a version that never was"
    );
    // Whoever read a version ran after its writer and before the next writer.
    let mut after: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut waits: HashMap<i64, usize> = done.iter().map(|(txn, ..)| (*txn, 0)).collect();
    for (txn, seen, _) in &done {
        for &(row, version) in seen {
            let mut edge = |from: i64, to: i64| {
                if from != to && from != 0 {
                    after.entry(from).or_default().push(to);
                    *waits.get_mut(&to).unwrap() += 1;
                }
            };
            edge(version, *txn);
            if let Some(&later) = next.get(&(row, version)) {
                edge(*txn, later);
            }
        }
    }
    let ready = waits.iter().filter(|(_, n)| **n == 0);
    let mut ready: Vec<i64> = ready.map(|(txn, _)| *txn).collect();
    let mut ordered = 0;
    while let Some(txn) = ready.pop() {
        ordered += 1;
        for later in after.remove(&txn).unwrap_or_default() {
            let left = waits.get_mut(&later).unwrap();
            *left -= 1;
            if *left == 0 {
                ready.push(later);
            }
        }
    }
    assert_eq!(ordered, done.len(), "no order explains what was read");
    let check: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

#[test]
fn histories_have_an_order() {
    let (runtime, client) = service(true);
    for vfs in ["order-a", "order-b"] {
        process(&runtime, &client, vfs, &Options::default());
    }
    check_history(&["order-a"], "one", 8, 60, || {});
    check_history(&["order-a", "order-b"], "two", 6, 40, || {});
}

#[test]
fn histories_have_an_order_when_the_coordinator_dies() {
    let (runtime, client) = service(true);
    let vfs = ["dies-a", "dies-b", "dies-c"];
    for vfs in vfs {
        process(&runtime, &client, vfs, &Options::default());
    }
    runtime.block_on(create(&client, "d")).unwrap();
    let (leader, running) = lead(&client, "d", 1000);
    check_history(&vfs, "d", 9, 150, || {
        thread::sleep(Duration::from_millis(700));
        // Like a crash: the lease stays, and connections break in the middle.
        leader.shutdown_background();
        thread::sleep(Duration::from_millis(1500));
        let (leader, running) = lead(&client, "d", 1000);
        thread::sleep(Duration::from_millis(500));
        running.stop.send(()).unwrap();
        leader.block_on(running.task).unwrap().unwrap();
    });
    drop(running.stop);
    let info = runtime.block_on(info(&client, "d")).unwrap();
    assert_eq!(info.coordinator, None);
}

#[test]
fn a_dead_coordinator_loses_and_repeats_nothing() {
    let (runtime, client) = service(true);
    let vfs = ["count-a", "count-b"];
    for vfs in vfs {
        process(&runtime, &client, vfs, &Options::default());
    }
    let db = connect(vfs[0], "c").unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, worker, round)")
        .unwrap();
    let (leader, _running) = lead(&client, "c", 1000);
    thread::scope(|scope| {
        let workers: Vec<_> = (0..6)
            .map(|worker| {
                scope.spawn(move || {
                    let mut db = connect(vfs[worker % 2], "c").unwrap();
                    for round in 0..150 {
                        persist(&mut db, |tx| {
                            tx.execute(
                                "INSERT INTO t(worker, round) VALUES (?1, ?2)",
                                [worker, round],
                            )
                        });
                    }
                })
            })
            .collect();
        thread::sleep(Duration::from_millis(400));
        leader.shutdown_background();
        workers
            .into_iter()
            .for_each(|worker| worker.join().unwrap());
    });
    assert_eq!(number(&db, "SELECT count(*) FROM t"), 900);
    let distinct = "SELECT count(*) FROM (SELECT DISTINCT worker, round FROM t)";
    assert_eq!(number(&db, distinct), 900);
}

#[test]
fn writers_of_different_pages_never_wait() {
    let (runtime, client) = service(true);
    for vfs in ["wide-a", "wide-b"] {
        process(&runtime, &client, vfs, &Options::default());
    }
    let db = connect("wide-a", "w").unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, pad BLOB)")
        .unwrap();
    for id in 0..8 {
        db.execute("INSERT INTO t VALUES (?1, 0, zeroblob(3500))", [id])
            .unwrap();
    }
    thread::scope(|scope| {
        for id in 0..8 {
            scope.spawn(move || {
                let mut db = connect(["wide-a", "wide-b"][id % 2], "w").unwrap();
                for _ in 0..50 {
                    let change = "UPDATE t SET n = n + 1 WHERE id = ?1";
                    let ((), refused) = persist(&mut db, |tx| tx.execute(change, [id]).map(drop));
                    assert_eq!(refused, 0);
                }
            });
        }
    });
    assert_eq!(number(&db, "SELECT min(n) * 1000 + max(n) FROM t"), 50_050);
    // Both processes and all threads together needed fewer commits than transactions.
    let commits = runtime.block_on(info(&client, "w")).unwrap().position;
    assert!(commits < 400, "{commits} commits");
}

#[test]
fn a_change_of_the_schema_refuses_older_writers() {
    let (_runtime, _client) = database(c"schema", Options::default());
    let mut db = connect("schema", "s").unwrap();
    db.execute_batch("CREATE TABLE a(x); CREATE TABLE b(x); INSERT INTO a VALUES (1)")
        .unwrap();
    let other = connect("schema", "s").unwrap();
    let tx = db.transaction().unwrap();
    tx.execute("UPDATE a SET x = 2", []).unwrap();
    other.execute_batch("CREATE INDEX i ON a(x)").unwrap();
    assert!(busy(&tx.commit().unwrap_err()));
    db.execute("UPDATE a SET x = 3", []).unwrap();
    let find = "SELECT x FROM a INDEXED BY i WHERE x > 0";
    assert_eq!(number(&db, find), 3);
}

/// Two transactions that each read what the other changes cannot both be right.
#[test]
fn write_skew_is_refused() {
    let (_runtime, _client) = database(c"skew", Options::default());
    let mut one = connect("skew", "s").unwrap();
    let mut two = connect("skew", "s").unwrap();
    one.execute_batch(
        "CREATE TABLE a(n); CREATE TABLE b(n); INSERT INTO a VALUES (1); INSERT INTO b VALUES (1)",
    )
    .unwrap();
    // SQLite has all pages in memory, and does not read them again.
    let both = "SELECT (SELECT n FROM a) + (SELECT n FROM b)";
    assert_eq!((number(&one, both), number(&two, both)), (2, 2));
    let (first, second) = (one.transaction().unwrap(), two.transaction().unwrap());
    assert_eq!((number(&first, both), number(&second, both)), (2, 2));
    first.execute("UPDATE a SET n = 0", []).unwrap();
    second.execute("UPDATE b SET n = 0", []).unwrap();
    first.commit().unwrap();
    assert!(busy(&second.commit().unwrap_err()));
    assert_eq!(number(&two, both), 1);
}

/// A statement that is still being read keeps its state across a commit of its connection.
#[test]
fn a_commit_during_a_query_keeps_its_state() {
    let (_runtime, _client) = database(c"open", Options::default());
    let db = connect("open", "o").unwrap();
    let other = connect("open", "o").unwrap();
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, n, pad); CREATE TABLE b(n);
         WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 50)
         INSERT INTO a SELECT i, 0, zeroblob(3000) FROM i",
    )
    .unwrap();
    let mut query = db.prepare("SELECT n FROM a ORDER BY id").unwrap();
    let mut rows = query.query([]).unwrap();
    rows.next().unwrap().unwrap();
    other.execute("UPDATE a SET n = 1", []).unwrap();
    db.execute("INSERT INTO b VALUES (1)", []).unwrap();
    // What it goes on to read is older than its own commit now.
    let again = db.execute("INSERT INTO b VALUES (2)", []);
    while let Some(row) = rows.next().unwrap() {
        assert_eq!(row.get::<_, i64>(0).unwrap(), 0);
    }
    drop(rows);
    let expected = 1 + i64::from(again.is_ok());
    assert_eq!(number(&other, "SELECT count(*) FROM b"), expected);
    assert_eq!(number(&db, "SELECT sum(n) FROM a"), 50);
}

#[test]
fn stale_reads_end_where_asked() {
    let (runtime, client) = service(true);
    process(&runtime, &client, "fresh", &Options::default());
    let options = Options {
        staleness: Duration::from_secs(3600),
        ..Options::default()
    };
    process(&runtime, &client, "stale", &options);
    let writer = connect("fresh", "s").unwrap();
    writer.execute_batch("CREATE TABLE t(x)").unwrap();
    let reader = connect("stale", "s").unwrap();
    let count = "SELECT count(*) FROM t";
    assert_eq!(number(&reader, count), 0);
    writer.execute("INSERT INTO t VALUES (1)", []).unwrap();
    assert_eq!(number(&reader, count), 0);
    let token = |db: &Connection| -> String {
        db.query_row("PRAGMA s3append_hlc", [], |row| row.get(0))
            .unwrap()
    };
    let stamp = token(&writer);
    assert!(token(&reader) < stamp);
    let after = format!("PRAGMA s3append_after = '{stamp}'");
    let answer: String = reader.query_row(&after, [], |row| row.get(0)).unwrap();
    assert_eq!(answer, stamp);
    assert_eq!(number(&reader, count), 1);
    // A writer that began with an old state is refused, and then sees the new one.
    writer.execute("INSERT INTO t VALUES (2)", []).unwrap();
    assert!(reader.execute("INSERT INTO t VALUES (3)", []).is_err());
    assert_eq!(number(&reader, count), 2);
    reader.execute("INSERT INTO t VALUES (3)", []).unwrap();
    assert_eq!(number(&writer, count), 3);
}

fn with(coordination: Coordination) -> Options {
    Options {
        coordination,
        ..Options::default()
    }
}

fn bump(db: &Connection) {
    while let Err(error) = db.execute("UPDATE n SET n = n + 1", []) {
        assert!(busy(&error), "{error}");
    }
}

/// Wait until a client coordinates a database, while two processes keep writing to it.
fn elected(runtime: &Runtime, client: &AppendClient, name: &str, a: &Connection, b: &Connection) {
    let started = Instant::now();
    loop {
        for db in [a, b] {
            bump(db);
        }
        let info = runtime.block_on(info(client, name)).unwrap();
        if info.coordinator.is_some() {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "no coordinator"
        );
    }
}

fn counter(vfs: &str, name: &str) -> Connection {
    let db = connect(vfs, name).unwrap();
    db.busy_timeout(Duration::from_secs(20)).unwrap();
    let table = "CREATE TABLE IF NOT EXISTS n(n INTEGER);
                 INSERT INTO n SELECT 0 WHERE NOT EXISTS (SELECT * FROM n)";
    db.execute_batch(table).unwrap();
    db
}

#[test]
fn a_client_coordinates_until_it_leaves() {
    let (runtime, client) = service(true);
    for vfs in ["elect-a", "elect-b", "elect-c"] {
        process(&runtime, &client, vfs, &Options::default());
    }
    let at = || runtime.block_on(info(&client, "e")).unwrap().coordinator;
    let a = counter("elect-a", "e");
    for _ in 0..20 {
        bump(&a);
    }
    assert_eq!(at(), None, "it is the only writer");
    let b = counter("elect-b", "e");
    elected(&runtime, &client, "e", &a, &b);
    let c = counter("elect-c", "e");
    let n = number(&c, "SELECT n FROM n");
    // Whichever of them it is, closing both ends the lease at once.
    drop((a, b));
    let started = Instant::now();
    assert_eq!(at(), None);
    bump(&c);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(number(&c, "SELECT n FROM n"), n + 1);
}

#[test]
fn a_client_leaves_for_one_that_cannot_ask_it() {
    let (runtime, client) = service(true);
    for vfs in ["leave-a", "leave-b"] {
        process(&runtime, &client, vfs, &Options::default());
    }
    process(&runtime, &client, "leave-c", &with(Coordination::None));
    let (a, b) = (counter("leave-a", "l"), counter("leave-b", "l"));
    elected(&runtime, &client, "l", &a, &b);
    let stop = &AtomicBool::new(false);
    thread::scope(|scope| {
        for db in [a, b] {
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    bump(&db);
                }
            });
        }
        let started = Instant::now();
        let c = counter("leave-c", "l");
        for _ in 0..20 {
            bump(&c);
        }
        let took = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        // It does not compete with a new one all the time. Slow machines need a while.
        assert!(took < Duration::from_secs(15), "{took:?}");
    });
    let info = runtime.block_on(info(&client, "l")).unwrap();
    assert_eq!(info.coordinator, None);
}

#[test]
fn a_standalone_coordinator_replaces_a_client() {
    let (runtime, client) = service(true);
    for vfs in ["yield-a", "yield-b"] {
        process(&runtime, &client, vfs, &Options::default());
    }
    let (a, b) = (counter("yield-a", "y"), counter("yield-b", "y"));
    elected(&runtime, &client, "y", &a, &b);
    let (_leader, _running) = lead(&client, "y", 1000);
    let at = || runtime.block_on(info(&client, "y")).unwrap().coordinator;
    let started = Instant::now();
    let before = at();
    // The client ends its lease before the other can take over, so there can be nobody.
    let after = loop {
        let now = at();
        if now.is_some() && now != before {
            break now;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{now:?}");
        thread::sleep(Duration::from_millis(20));
    };
    for db in [&a, &b] {
        bump(db);
    }
    assert_eq!(at(), after);
}

#[test]
fn the_uri_chooses_who_coordinates() {
    let (_runtime, _client) = database(c"uri", Options::default());
    let open = |mode: &str| {
        let uri = format!("file:u?vfs=uri&coordination={mode}");
        let db = Connection::open(uri)?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS t(a); INSERT INTO t VALUES (1)")
    };
    for mode in ["none", "in-process", "standalone"] {
        open(mode).unwrap();
    }
    assert!(open("other").is_err());
    assert_eq!(
        number(&connect("uri", "u").unwrap(), "SELECT count(*) FROM t"),
        3
    );
}

/// Processes of all kinds, of which those that coordinate end all the time.
#[test]
fn histories_have_an_order_whoever_coordinates() {
    let (runtime, client) = service(true);
    let vfs = ["mixed-a", "mixed-b", "mixed-c", "mixed-d"];
    let modes = [
        Coordination::InProcess,
        Coordination::InProcess,
        Coordination::Standalone,
        Coordination::None,
    ];
    let mut own = Vec::new();
    for (vfs, mode) in vfs.iter().zip(modes) {
        let process_runtime = Runtime::new().unwrap();
        process(&process_runtime, &client, vfs, &with(mode));
        own.push(process_runtime);
    }
    // Without the last, which would keep the others from coordinating.
    check_history(&vfs[..3], "m", 9, 150, || {});
    let led = runtime.block_on(info(&client, "m")).unwrap();
    println!("{led:?}");
    check_history(&vfs, "n", 8, 80, || {
        let (_leader, running) = lead(&client, "n", 1000);
        thread::sleep(Duration::from_millis(300));
        running.stop.send(()).unwrap();
        _leader.block_on(running.task).unwrap().unwrap();
    });
}

/// The coordinator can change between the beginning and the commit of a transaction. The
/// next one must not mistake what it saw for something of its own.
#[test]
fn what_one_process_accepted_means_nothing_to_another() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "t").await.unwrap();
        let mut a = Volume::open(&client, "t", 1 << 20).await.unwrap();
        a.write_at(0, &[1; 3 * BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        let mut b = Volume::open(&client, "t", 1 << 20).await.unwrap();
        let (turn, _) = a.hub.turn(&a.view.snapshot.base).await.unwrap();
        a.view.reset(a.hub.speculate(&turn).await.unwrap());
        // Both have accepted equally many by now.
        for value in 2..5 {
            b.write_at(BLOCK as u64, &[value; BLOCK]).await.unwrap();
            assert!(b.commit().await.unwrap());
        }
        a.write_at(BLOCK as u64, &[9; BLOCK]).await.unwrap();
        let mut txn = a.view.txn(&a.hub.store).await.unwrap().unwrap();
        for order in 0..8 {
            let (epoch, _) = txn.base.accepted.unwrap();
            txn.base.accepted = Some((epoch, order));
            let outcome = b.hub.accept(txn.clone(), None, None).await;
            assert!(matches!(outcome, Outcome::Conflict), "{outcome:?}");
        }
    });
}

#[test]
fn histories_have_an_order_while_coordinators_come_and_go() {
    let (runtime, client) = service(true);
    let vfs = ["go-a", "go-b", "go-c", "go-d", "go-e"];
    for vfs in vfs {
        process(&runtime, &client, vfs, &Options::default());
    }
    check_history(&vfs, "g", 5, 200, || {});
}

#[test]
fn a_coordinator_catches_up_with_those_who_have_read_further() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "u").await.unwrap();
        let mut a = Volume::open(&client, "u", 1 << 20).await.unwrap();
        let b = Volume::open(&client, "u", 1 << 20).await.unwrap();
        a.write_at(0, &[1; 2 * BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        a.write_at(BLOCK as u64, &[2; BLOCK]).await.unwrap();
        let txn = a.view.txn(&a.hub.store).await.unwrap().unwrap();
        let outcome = b.hub.accept(txn, None, None).await;
        assert!(matches!(outcome, Outcome::Stored { .. }), "{outcome:?}");
    });
}

#[test]
fn the_first_change_by_another_process_refuses_nothing() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "f").await.unwrap();
        let mut a = Volume::open(&client, "f", 1 << 20).await.unwrap();
        a.write_at(0, &[1; 3 * BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        let mut b = Volume::open(&client, "f", 1 << 20).await.unwrap();
        // Both count up in the first block, as SQLite does.
        for (volume, block) in [(&mut a, 1), (&mut b, 2)] {
            volume.write_at(24, &[0, 0, 0, 9]).await.unwrap();
            let offset = block * BLOCK as u64;
            volume.write_at(offset, &[7; BLOCK]).await.unwrap();
        }
        assert!(a.commit().await.unwrap());
        // Another connection of the second process asks for the latest state.
        b.hub.sync(Instant::now()).await.unwrap();
        assert!(b.commit().await.unwrap());
    });
}

#[test]
fn histories_have_an_order_on_a_slow_store() {
    let (runtime, client) = slow_service(20, 40);
    let vfs = ["slow-a", "slow-b"];
    for vfs in vfs {
        process(&runtime, &client, vfs, &Options::default());
    }
    check_history(&vfs, "h", 6, 12, || ());
}

#[test]
fn a_slow_store_does_not_slow_down_scans_and_groups() {
    let (runtime, client) = slow_service(100, 100);
    for vfs in ["fast-a", "fast-b"] {
        process(&runtime, &client, vfs, &with(Coordination::None));
    }
    let db = connect("fast-a", "s").unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, pad BLOB);
         WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 4000)
         INSERT INTO t SELECT i, randomblob(3000) FROM i;",
    )
    .unwrap();
    // 12 MB, which are about 90 chunks that would take 200 ms or more each.
    let cold = connect("fast-b", "s").unwrap();
    let started = Instant::now();
    assert_eq!(number(&cold, "SELECT sum(length(pad)) FROM t"), 12_000_000);
    assert!(
        started.elapsed() < Duration::from_secs(9),
        "{:?}",
        started.elapsed()
    );
    // Each commit takes 200 ms or more, and one for each change would take 32 s.
    let started = Instant::now();
    thread::scope(|scope| {
        for id in 0..16 {
            scope.spawn(move || {
                let db = connect("fast-a", "s").unwrap();
                db.busy_timeout(Duration::from_secs(20)).unwrap();
                for _ in 0..10 {
                    while let Err(error) =
                        db.execute("UPDATE t SET pad = 'x' WHERE id = ?1", [id * 9 + 1])
                    {
                        assert!(busy(&error), "{error}");
                    }
                }
            });
        }
    });
    assert!(
        started.elapsed() < Duration::from_secs(16),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_query_of_the_first_page_is_not_stale() {
    let (runtime, client) = slow_service(20, 40);
    for vfs in ["page-a", "page-b"] {
        process(&runtime, &client, vfs, &with(Coordination::None));
    }
    let c1 = connect("page-a", "p").unwrap();
    c1.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES(1,0),(2,0);")
        .unwrap();
    let c2 = connect("page-a", "p").unwrap();
    let c3 = connect("page-b", "p").unwrap();
    assert_eq!(number(&c3, "PRAGMA user_version"), 0);
    // Two writers get in each other's way, so that writers take turns.
    c1.execute_batch("BEGIN; SELECT * FROM t;").unwrap();
    c2.execute_batch("UPDATE t SET v = v + 1").unwrap();
    assert!(c1.execute_batch("UPDATE t SET v = v + 1; COMMIT").is_err());
    let _ = c1.execute_batch("ROLLBACK");

    c1.execute_batch("BEGIN").unwrap();
    number(&c1, "SELECT sum(v) FROM t");
    c2.execute_batch("BEGIN").unwrap();
    number(&c2, "SELECT sum(v) FROM t");
    // Another process commits, and is told so.
    c3.execute_batch("PRAGMA user_version = 7").unwrap();
    let writer = thread::spawn(move || c1.execute_batch("UPDATE t SET v = v + 1; COMMIT"));
    thread::sleep(Duration::from_millis(6));
    // This waits for the turn, which it keeps for the next transaction.
    let _ = c2.execute_batch("UPDATE t SET v = v + 1");
    let _ = c2.execute_batch("ROLLBACK");
    let seen = number(&c2, "PRAGMA user_version");
    let _ = writer.join().unwrap();
    assert_eq!(seen, 7, "a query saw a state from before it began");
}

#[test]
fn a_coordinator_accepts_what_began_before_it_opened_the_database() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "o").await.unwrap();
        let mut a = Volume::open(&client, "o", 1 << 20).await.unwrap();
        a.write_at(0, &[1; 5 * BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        // Each reads one block and writes another, and counts up in the first.
        let mut old = Vec::new();
        for (read, write) in [(1, 2), (4, 2), (1, 3)] {
            let mut volume = Volume::open(&client, "o", 1 << 20).await.unwrap();
            let mut block = [0; BLOCK];
            let at = |block: usize| (block * BLOCK) as u64;
            volume.read_at(at(read), &mut block).await.unwrap();
            volume.write_at(24, &[0, 0, 0, 9]).await.unwrap();
            volume.write_at(at(write), &[7; BLOCK]).await.unwrap();
            old.push(volume.view.txn(&volume.hub.store).await.unwrap().unwrap());
        }
        // One that reads what the first block says about the schema.
        let mut schema = old[0].clone();
        (schema.id, schema.rest) = ("schema".into(), true);
        old.push(schema);
        a.write_at(24, &[0, 0, 0, 8]).await.unwrap();
        a.write_at(4 * BLOCK as u64, &[8; BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        let b = Volume::open(&client, "o", 1 << 20).await.unwrap();
        // The second has read what has changed since, and the third nothing that has.
        for (txn, stored) in old.into_iter().zip([true, false, true, false]) {
            let outcome = b.hub.accept(txn, None, None).await;
            assert_eq!(
                matches!(outcome, Outcome::Stored { .. }),
                stored,
                "{outcome:?}"
            );
        }
        // The schema changes before another process opens the database.
        a.refresh().await.unwrap();
        a.write_at(24, &[0, 0, 0, 20]).await.unwrap();
        a.write_at(BLOCK as u64, &[9; BLOCK]).await.unwrap();
        let old = a.view.txn(&a.hub.store).await.unwrap().unwrap();
        a.refresh().await.unwrap();
        a.write_at(43, &[2]).await.unwrap();
        assert!(a.commit().await.unwrap());
        let c = Volume::open(&client, "o", 1 << 20).await.unwrap();
        let outcome = c.hub.accept(old, None, None).await;
        assert!(matches!(outcome, Outcome::Conflict), "{outcome:?}");
    });
}

#[test]
fn a_transaction_is_not_in_its_own_way_after_a_lease() {
    let (runtime, client) = service(true);
    runtime.block_on(async {
        create(&client, "l").await.unwrap();
        let mut a = Volume::open(&client, "l", 1 << 20).await.unwrap();
        a.write_at(0, &[1; 2 * BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
        let b = Volume::open(&client, "l", 1 << 20).await.unwrap();
        let lease = Lease {
            url: "http://127.0.0.1:9".into(),
            term: "elsewhere".into(),
            ms: 300,
            host: Some("another host".into()),
            client: true,
            doubt: 0,
        };
        assert!(b.hub.claim(lease).await.unwrap());
        // The first process accepts this, learns of the lease only when it stores it, and
        // accepts it again when the lease is over.
        let mut block = [0; BLOCK];
        a.read_at(BLOCK as u64, &mut block).await.unwrap();
        a.write_at(BLOCK as u64, &[2; BLOCK]).await.unwrap();
        assert!(a.commit().await.unwrap());
    });
}

/// Another way to the service, on which all answers take a second while the flag is set.
fn delayed(runtime: &Runtime, client: &AppendClient) -> (AppendClient, Arc<AtomicBool>) {
    let slow = Arc::new(AtomicBool::new(false));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0");
    let listener = runtime.block_on(listener).unwrap();
    let address = listener.local_addr().unwrap();
    let service = client.endpoint().authority().unwrap().to_string();
    let late = slow.clone();
    runtime.spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            let mut to = tokio::net::TcpStream::connect(&service).await.unwrap();
            let late = late.clone();
            tokio::spawn(async move {
                let ((mut a, mut b), (mut c, mut d)) = (from.split(), to.split());
                let back = async {
                    let mut bytes = vec![0; 1 << 16];
                    while let Ok(n @ 1..) = c.read(&mut bytes).await {
                        if late.load(Ordering::Relaxed) {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                        if b.write_all(&bytes[..n]).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::join!(tokio::io::copy(&mut a, &mut d), back)
            });
        }
    });
    let far = AppendClient::builder(format!("http://{address}").parse().unwrap());
    (far.allow_http(true).build().unwrap(), slow)
}

#[test]
fn nobody_misses_what_another_has_read_from_the_journal() {
    let (runtime, client) = service(true);
    let (far, slow) = delayed(&runtime, &client);
    process(&runtime, &client, "seen-near", &Options::default());
    let alone = Options {
        coordination: Coordination::None,
        ..Options::default()
    };
    process(&runtime, &client, "seen-alone", &alone);
    let writer = connect("seen-near", "h").unwrap();
    writer
        .execute_batch("CREATE TABLE t(n); INSERT INTO t VALUES (0)")
        .unwrap();
    let (_leader, running) = lead(&far, "h", 5000);
    let (near, alone) = (connect("seen-near", "h"), connect("seen-alone", "h"));
    let (near, alone) = (near.unwrap(), alone.unwrap());
    let read = |db: &Connection| number(db, "SELECT n FROM t");
    assert_eq!((read(&near), read(&alone)), (0, 0));
    // The coordinator stores a commit, and learns of it only later.
    slow.store(true, Ordering::Relaxed);
    thread::scope(|scope| {
        scope.spawn(move || writer.execute("UPDATE t SET n = 1", []).unwrap());
        while read(&alone) == 0 {}
        assert_eq!(read(&near), 1);
        slow.store(false, Ordering::Relaxed);
    });
    // The same when it ends its lease, and another process commits.
    read(&near);
    slow.store(true, Ordering::Relaxed);
    drop(running.stop);
    while runtime
        .block_on(info(&client, "h"))
        .unwrap()
        .coordinator
        .is_some()
    {}
    alone.execute("UPDATE t SET n = 2", []).unwrap();
    assert_eq!(read(&near), 2);
    slow.store(false, Ordering::Relaxed);
}
