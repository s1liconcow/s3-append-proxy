//! Runs against an append service in this process's child. Build it first:
//! `cargo build --release -p append-proxy`.
use append_pages::{branch, create, sqlite, AppendClient, Conflict, Volume};
use rusqlite::{Connection, ErrorCode};
use std::{
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};
use tokio::runtime::Runtime;

struct Service {
    child: Child,
    client: AppendClient,
    runtime: Runtime,
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn service() -> Service {
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../target/release/append-proxy"
    );
    let child = Command::new(path)
        .args([
            "--memory",
            "--local-state-bytes",
            "536870912",
            "--listen",
            &address.to_string(),
        ])
        .spawn()
        .expect("build append-proxy first");
    while TcpStream::connect(address).is_err() {
        thread::sleep(Duration::from_millis(10));
    }
    let client = AppendClient::builder(format!("http://{address}").parse().unwrap());
    let client = client.allow_http(true).build().unwrap();
    Service {
        child,
        client,
        runtime: Runtime::new().unwrap(),
    }
}

impl Service {
    fn open(&self, name: &str, exclusive: bool) -> Volume {
        let runtime = self.runtime.handle().clone();
        Volume::open(runtime, self.client.clone(), name, exclusive, 1 << 20).unwrap()
    }
}

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// Random writes, truncations, flushes, crashes and branches against a plain vector.
#[test]
fn matches_a_model_across_crashes_and_branches() {
    let service = service();
    let mut random = Random(7);
    service
        .runtime
        .block_on(create(&service.client, "v0"))
        .unwrap();
    let mut volume = service.open("v0", true);
    let (mut now, mut stored) = (Vec::new(), Vec::new());
    let mut history = Vec::new();
    let mut frozen: Option<(String, Vec<u8>)> = None;
    let mut name = "v0".to_owned();
    for step in 0..4000 {
        match random.below(100) {
            0..60 => {
                let offset = random.below(3 << 20) as usize;
                let limit = if random.below(20) == 0 { 700_000 } else { 9000 };
                let length = 1 + random.below(limit) as usize;
                let bytes = vec![random.below(255) as u8 + 1; length];
                volume.write_at(offset as u64, &bytes).unwrap();
                let end = now.len().max(offset + length);
                now.resize(end, 0);
                now[offset..offset + length].copy_from_slice(&bytes);
            }
            60..64 => {
                let size = random.below(4 << 20) as usize;
                volume.set_size(size as u64).unwrap();
                now.resize(size, 0);
            }
            64..84 => {
                volume.flush().unwrap();
                stored.clone_from(&now);
                if random.below(20) == 0 {
                    history.push((name.clone(), volume.position(), stored.clone()));
                }
            }
            84..87 => {
                // Unflushed writes are lost as a whole.
                volume = service.open(&name, true);
                now.clone_from(&stored);
            }
            87 => {
                let new = format!("v{step}");
                let latest = (name.clone(), volume.position(), stored.clone());
                let pick = random.below(history.len() as u64 + 1) as usize;
                let (from, at, contents) = history.get(pick).unwrap_or(&latest).clone();
                let branch = branch(&service.client, &from, &new, Some(at));
                service.runtime.block_on(branch).unwrap();
                frozen = Some((name, stored));
                name = new;
                volume = service.open(&name, true);
                (now, stored) = (contents.clone(), contents);
            }
            _ => {
                let offset = random.below(4 << 20) as usize;
                let mut bytes = vec![9; 1 + random.below(300_000) as usize];
                volume.read_at(offset as u64, &mut bytes).unwrap();
                let expected = (offset..offset + bytes.len()).map(|i| *now.get(i).unwrap_or(&0));
                assert!(
                    expected.eq(bytes.iter().copied()),
                    "wrong bytes at step {step}"
                );
            }
        }
        assert_eq!(volume.size(), now.len() as u64, "size at step {step}");
    }
    let (name, contents) = frozen.expect("the run made a branch");
    let volume = service.open(&name, false);
    let mut bytes = vec![0; contents.len()];
    volume.read_at(0, &mut bytes).unwrap();
    assert!(bytes == contents, "a branch changed its parent");
}

#[test]
fn a_new_owner_stops_a_busy_writer() {
    let service = service();
    service
        .runtime
        .block_on(create(&service.client, "v"))
        .unwrap();
    for round in 0..20u8 {
        let old = service.open("v", true);
        let count = AtomicU64::new(0);
        thread::scope(|scope| {
            let writer = scope.spawn(|| loop {
                let n = count.load(Ordering::SeqCst) + 1;
                old.write_at(0, &n.to_le_bytes()).unwrap();
                match old.flush() {
                    Ok(()) => count.store(n, Ordering::SeqCst),
                    Err(error) => return assert!(error.is::<Conflict>(), "{error:#}"),
                }
            });
            thread::sleep(Duration::from_millis(5 + u64::from(round)));
            let new = service.open("v", true);
            let mut seen = [0; 8];
            new.read_at(0, &mut seen).unwrap();
            writer.join().unwrap();
            assert_eq!(u64::from_le_bytes(seen), count.load(Ordering::SeqCst));
            new.write_at(0, &[0; 8]).unwrap();
            new.flush().unwrap();
        });
        assert!(
            old.write_at(0, &[1]).is_err(),
            "a displaced writer must stay stopped"
        );
    }
}

/// Transfers between accounts from several connections, each with its own state.
#[test]
fn sqlite_transactions_are_serializable() {
    let service = service();
    service
        .runtime
        .block_on(create(&service.client, "bank"))
        .unwrap();
    let runtime = service.runtime.handle().clone();
    sqlite::register(c"test", runtime, service.client.clone(), 1 << 20).unwrap();
    let connect = || sqlite::connect("test", "bank").unwrap();
    connect()
        .execute_batch(
            "CREATE TABLE account(id INTEGER PRIMARY KEY, amount INTEGER, note BLOB);
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 199)
             INSERT INTO account SELECT i, 100, randomblob(500) FROM n;
             CREATE TABLE done(id INTEGER PRIMARY KEY, worker INTEGER);",
        )
        .unwrap();
    let conflicts = AtomicU64::new(0);
    let transfer = |db: &mut Connection, random: &mut Random, worker: i64| {
        let (from, to) = (random.below(200) as i64, random.below(200) as i64);
        let tx = db.transaction()?;
        let have: i64 = tx.query_row("SELECT amount FROM account WHERE id=?1", [from], |r| {
            r.get(0)
        })?;
        let amount = (random.below(50) as i64).min(have);
        let change =
            "UPDATE account SET amount = amount + ?2, note = randomblob(600) WHERE id = ?1";
        tx.execute(change, [from, -amount])?;
        tx.execute(change, [to, amount])?;
        tx.execute("INSERT INTO done(worker) VALUES (?1)", [worker])?;
        if random.below(10) == 0 {
            return tx.rollback().map(|()| false);
        }
        tx.commit().map(|()| true)
    };
    thread::scope(|scope| {
        for worker in 0..4 {
            let (transfer, conflicts, connect) = (&transfer, &conflicts, &connect);
            scope.spawn(move || {
                let mut db = connect();
                let mut random = Random(worker as u64 + 1);
                let mut finished = 0;
                while finished < 60 {
                    match transfer(&mut db, &mut random, worker) {
                        Ok(true) => finished += 1,
                        Ok(false) => {}
                        Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                            conflicts.fetch_add(1, Ordering::Relaxed);
                            thread::sleep(Duration::from_millis(random.below(10)));
                        }
                        Err(error) => panic!("{error}"),
                    }
                    let sum = "SELECT sum(amount) FROM account";
                    let total: i64 = db.query_row(sum, [], |r| r.get(0)).unwrap();
                    assert_eq!(total, 20_000, "a reader saw part of a transaction");
                }
            });
        }
    });
    let db = connect();
    let done: i64 = db
        .query_row("SELECT count(*) FROM done", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        done, 240,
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
