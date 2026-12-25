//! Measures SQLite on a volume: `sqlite-bench ENDPOINT NAME MIB`.
use anyhow::Result;
use append_pages::{branch, create, sqlite, AppendClient};
use std::time::Instant;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (endpoint, name, mib) = (&args[1], &args[2], args[3].parse::<u64>()?);
    let runtime = tokio::runtime::Runtime::new()?;
    let client = AppendClient::builder(endpoint.parse()?)
        .allow_http(true)
        .build()?;
    sqlite::register(c"pages", runtime.handle().clone(), client.clone(), 64 << 20)?;
    let rows = mib * 1024;
    if runtime.block_on(create(&client, name)).is_ok() {
        let start = Instant::now();
        let mut db = sqlite::connect("pages", name)?;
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
        println!("load {mib} MiB: {:.2} s", start.elapsed().as_secs_f64());
    }
    let start = Instant::now();
    let mut db = sqlite::connect("pages", name)?;
    let read = "SELECT length(body) FROM t WHERE id = ?1";
    let _: i64 = db.query_row(read, [rows / 2], |r| r.get(0))?;
    println!(
        "open and first row: {:.1} ms",
        start.elapsed().as_secs_f64() * 1e3
    );

    let mut times = Vec::new();
    for i in 0..60 {
        let start = Instant::now();
        let id = i * 7919 % rows;
        let _: i64 = db.query_row(read, [id], |r| r.get(0))?;
        times.push(start.elapsed());
    }
    times.sort();
    println!(
        "random row, mostly cold: p50 {:.2} ms",
        times[30].as_secs_f64() * 1e3
    );

    let (start, mut n) = (Instant::now(), 0);
    while start.elapsed().as_secs() < 4 {
        db.execute(
            "UPDATE t SET body = randomblob(1000) WHERE id = ?1",
            [n * 104_729 % rows],
        )?;
        n += 1;
    }
    println!(
        "one-row commits: {:.0}/s",
        n as f64 / start.elapsed().as_secs_f64()
    );

    let (start, mut n) = (Instant::now(), 0u64);
    let tx = db.transaction()?;
    while start.elapsed().as_secs() < 2 {
        let id = n * 104_729 % 1000;
        let _: i64 = tx.query_row(read, [id], |r| r.get(0))?;
        n += 1;
    }
    drop(tx);
    println!(
        "warm reads in one transaction: {:.0}/s",
        n as f64 / start.elapsed().as_secs_f64()
    );

    let start = Instant::now();
    let copy = format!("{name}-b{}", std::process::id());
    runtime.block_on(branch(&client, name, &copy, None))?;
    let other = sqlite::connect("pages", &copy)?;
    other.execute("DELETE FROM t WHERE id < 10", [])?;
    println!(
        "branch, open and write to it: {:.1} ms",
        start.elapsed().as_secs_f64() * 1e3
    );
    let count = "SELECT count(*) FROM t WHERE id < 10";
    let kept: i64 = db.query_row(count, [], |r| r.get(0))?;
    assert_eq!(kept, 10, "a write to the branch reached its parent");
    Ok(())
}
