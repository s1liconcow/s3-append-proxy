//! Measure a database: `sqlite-bench ENDPOINT NAME MIB`. Fills a new one first.
use anyhow::Result;
use append_sqlite::{branch, exists, register, AppendClient, At, Options};
use rusqlite::{Connection, OpenFlags};
use std::time::Instant;

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1e3
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (endpoint, name, mib) = (&args[1], &args[2], args[3].parse::<u64>()?);
    let runtime = tokio::runtime::Runtime::new()?;
    let client = AppendClient::builder(endpoint.parse()?).allow_http(true);
    let client = client.build()?;
    let handle = runtime.handle().clone();
    register(c"s3append", handle, client.clone(), Options::default())?;
    let connect =
        |name: &str| Connection::open_with_flags_and_vfs(name, OpenFlags::default(), "s3append");
    let rows = mib * 1024;
    if !runtime.block_on(exists(&client, name))? {
        let start = Instant::now();
        let mut db = connect(name)?;
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body BLOB)", [])?;
        for first in (0..rows).step_by(10_000) {
            let tx = db.transaction()?;
            {
                let mut insert = tx.prepare("INSERT INTO t VALUES (?1, randomblob(1000))")?;
                for id in first..(first + 10_000).min(rows) {
                    insert.execute([id])?;
                }
            }
            tx.commit()?;
        }
        println!("load {mib} MiB: {:.2} s", ms(start) / 1e3);
    }
    let db = connect(name)?;
    let start = Instant::now();
    let _: i64 = db.query_row("SELECT sum(length(body)) FROM t", [], |r| r.get(0))?;
    println!("read all rows: {:.0} ms", ms(start));
    drop(db);

    let start = Instant::now();
    let mut db = connect(name)?;
    let read = "SELECT length(body) FROM t WHERE id = ?1";
    let _: i64 = db.query_row(read, [rows / 2], |r| r.get(0))?;
    println!("open and first row: {:.1} ms", ms(start));

    let mut times = Vec::new();
    for i in 0..60 {
        let start = Instant::now();
        let _: i64 = db.query_row(read, [i * 7919 % rows], |r| r.get(0))?;
        times.push(ms(start));
    }
    times.sort_by(f64::total_cmp);
    println!("random row, mostly cold: p50 {:.2} ms", times[30]);

    let (start, mut n) = (Instant::now(), 0u64);
    while ms(start) < 4e3 {
        let update = "UPDATE t SET body = randomblob(1000) WHERE id = ?1";
        db.execute(update, [n * 104_729 % rows])?;
        n += 1;
    }
    println!("one-row commits: {:.2}/s", n as f64 / ms(start) * 1e3);

    let (start, mut n) = (Instant::now(), 0u64);
    let tx = db.transaction()?;
    while ms(start) < 2e3 {
        let _: i64 = tx.query_row(read, [n * 104_729 % 1000], |r| r.get(0))?;
        n += 1;
    }
    drop(tx);
    println!(
        "warm reads in one transaction: {:.2}/s",
        n as f64 / ms(start) * 1e3
    );

    let start = Instant::now();
    let copy = format!("{name}-{}", std::process::id());
    runtime.block_on(branch(&client, name, &copy, At::Latest))?;
    let other = connect(&copy)?;
    other.execute("DELETE FROM t WHERE id < 10", [])?;
    println!("branch, open and write to it: {:.1} ms", ms(start));
    Ok(())
}
