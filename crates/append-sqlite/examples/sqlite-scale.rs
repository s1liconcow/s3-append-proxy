//! Measure many connections: `sqlite-scale ENDPOINT NAME PROCESSES WRITERS READERS SECONDS`.
//! `S3_APPEND_SQLITE_COORDINATION` and the other settings of the extension apply.
//!
//! Threads stand for the writers and readers. They are spread over as many VFSs, which
//! share nothing with each other, as there would be processes. Each writer changes a row
//! of its own at first, and then all insert into the same table.
use anyhow::{bail, Result};
use append_sqlite::{register, AppendClient, Options};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::{
    ffi::CString,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

fn connect(process: usize, name: &str) -> rusqlite::Result<Connection> {
    let vfs = format!("process-{process}");
    Connection::open_with_flags_and_vfs(name, OpenFlags::default(), vfs.as_str())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (endpoint, name) = (&args[1], &args[2]);
    let number = |i: usize| args[i].parse::<usize>();
    let (processes, writers, readers) = (number(3)?, number(4)?, number(5)?);
    let time = Duration::from_secs(number(6)? as u64);
    let runtime = tokio::runtime::Runtime::new()?;
    for process in 0..processes {
        let client = AppendClient::builder(endpoint.parse()?).allow_http(true);
        let vfs = CString::new(format!("process-{process}"))?;
        let handle = runtime.handle().clone();
        register(&vfs, handle, client.build()?, Options::from_env()?)?;
    }
    let db = connect(0, name)?;
    db.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS own(id INTEGER PRIMARY KEY, n INTEGER, pad BLOB);
         CREATE TABLE IF NOT EXISTS log(id INTEGER PRIMARY KEY, writer INTEGER, body BLOB);
         WITH RECURSIVE i(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM i WHERE i < {})
         INSERT OR IGNORE INTO own SELECT i, 0, zeroblob(3000) FROM i",
        writers.max(1000)
    ))?;
    for (label, change) in [
        ("own rows", "UPDATE own SET n = n + 1 WHERE id = ?1"),
        (
            "same table",
            "INSERT INTO log(writer, body) VALUES (?1, randomblob(100))",
        ),
    ] {
        let (refused, reads) = (AtomicU64::new(0), AtomicU64::new(0));
        let ready = std::sync::Barrier::new(writers + readers);
        let mut times: Vec<f64> = thread::scope(|scope| {
            for reader in 0..readers {
                let (reads, ready) = (&reads, &ready);
                scope.spawn(move || {
                    let db = connect(reader % processes, name).expect("open");
                    let mut read = db.prepare("SELECT n FROM own WHERE id = ?1").expect("SQL");
                    ready.wait();
                    let start = Instant::now();
                    for i in 0.. {
                        if start.elapsed() > time {
                            break;
                        }
                        let row = (reader * 31 + i * 7) % 1000;
                        let _: i64 = read.query_row([row], |row| row.get(0)).expect("read");
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            let threads: Vec<_> = (0..writers)
                .map(|writer| {
                    let (refused, ready) = (&refused, &ready);
                    scope.spawn(move || {
                        let db = connect(writer % processes, name).expect("open");
                        db.busy_timeout(Duration::from_secs(60)).expect("timeout");
                        ready.wait();
                        let start = Instant::now();
                        let mut times = Vec::new();
                        while start.elapsed() < time {
                            let begin = Instant::now();
                            loop {
                                match db.execute(change, [writer]) {
                                    Ok(_) => break,
                                    Err(e)
                                        if e.sqlite_error_code()
                                            == Some(ErrorCode::DatabaseBusy) =>
                                    {
                                        refused.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(error) => panic!("{error}"),
                                }
                            }
                            times.push(begin.elapsed().as_secs_f64() * 1e3);
                        }
                        times
                    })
                })
                .collect();
            let times = threads
                .into_iter()
                .map(|thread| thread.join().expect("writer"));
            times.flatten().collect()
        });
        times.sort_by(f64::total_cmp);
        let at = |part: f64| times.get((times.len() as f64 * part) as usize).copied();
        println!(
            "{label}: {:.0} commits/s, p50 {:.1} ms, p99 {:.1} ms, {} refused, {:.0} reads/s",
            times.len() as f64 / time.as_secs_f64(),
            at(0.5).unwrap_or(0.0),
            at(0.99).unwrap_or(0.0),
            refused.into_inner(),
            reads.into_inner() as f64 / time.as_secs_f64(),
        );
    }
    let check: String = db.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
    if check != "ok" {
        bail!("{check}");
    }
    Ok(())
}
