//! A database node for Jepsen: `sqlite-node ADDRESS DATABASE`.
//!
//! Each TCP connection has a SQLite connection of its own. A line is one transaction, as
//! a JSON list of `["append", key, value]` and `["r", key, null]`, or the word `check`.
//! The answer says whether it was committed (`ok`), was not (`fail`), or may be (`info`).
use anyhow::{Context, Result};
use append_sqlite::{register, AppendClient, Options};
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

fn connect(name: &str) -> rusqlite::Result<Connection> {
    Connection::open_with_flags_and_vfs(name, OpenFlags::default(), c"s3append")
}

fn busy(error: &rusqlite::Error) -> bool {
    error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
}

/// Run the operations of a transaction, and fill in what they read.
fn work(tx: &rusqlite::Transaction, operations: &mut [Value]) -> rusqlite::Result<()> {
    for operation in operations {
        let key = operation[1].as_i64().unwrap_or_default();
        if operation[0] == "append" {
            // The padding spreads the rows over several pages.
            tx.execute(
                "INSERT INTO lists VALUES (?1, ?2, zeroblob(900))
                 ON CONFLICT(k) DO UPDATE SET v = v || ',' || excluded.v",
                (key, operation[2].to_string()),
            )?;
        } else {
            let read = "SELECT v FROM lists WHERE k = ?1";
            let list: Option<String> = tx.query_row(read, [key], |row| row.get(0)).optional()?;
            let list = list.map(|list| {
                let numbers = list.split(',').filter_map(|n| n.parse::<i64>().ok());
                numbers.collect::<Vec<_>>()
            });
            operation[2] = json!(list);
        }
    }
    Ok(())
}

fn answer(db: &mut Connection, line: &str) -> Value {
    if line.trim() == "check" {
        let check = db.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0));
        return match check {
            Ok(check) => json!({"type": "ok", "value": check}),
            Err(error) => json!({"type": "fail", "error": error.to_string()}),
        };
    }
    let mut operations: Vec<Value> = match serde_json::from_str(line) {
        Ok(operations) => operations,
        Err(error) => return json!({"type": "fail", "error": error.to_string()}),
    };
    let tx = match db.transaction() {
        Ok(tx) => tx,
        Err(error) => return json!({"type": "fail", "error": error.to_string()}),
    };
    if let Err(error) = work(&tx, &mut operations) {
        return json!({"type": "fail", "error": error.to_string()});
    }
    match tx.commit() {
        Ok(()) => json!({"type": "ok", "value": operations}),
        Err(error) if busy(&error) => json!({"type": "fail", "error": "busy"}),
        Err(error) => json!({"type": "info", "error": error.to_string()}),
    }
}

fn serve(stream: TcpStream, name: &str) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut db = connect(name)?;
    let mut output = stream.try_clone()?;
    for line in BufReader::new(stream).lines() {
        let mut reply = answer(&mut db, &line?).to_string();
        reply.push('\n');
        output.write_all(reply.as_bytes())?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (address, name) = (&args[1], args[2].clone());
    let endpoint = std::env::var("APPEND_ENDPOINT").context("APPEND_ENDPOINT")?;
    let client = AppendClient::builder(endpoint.parse()?).allow_http(true);
    let client = client.bearer_token(std::env::var("APPEND_BEARER_TOKEN")?);
    let runtime = tokio::runtime::Runtime::new()?;
    let options = Options::from_env()?;
    println!("{address}: {options:?}");
    let handle = runtime.handle().clone();
    register(c"s3append", handle, client.build()?, options)?;
    let table = "CREATE TABLE IF NOT EXISTS lists(k INTEGER PRIMARY KEY, v TEXT, pad BLOB)";
    while let Err(error) = connect(&name).and_then(|db| db.execute_batch(table)) {
        eprintln!("{error}");
        thread::sleep(Duration::from_millis(200));
    }
    let listener = TcpListener::bind(address)?;
    for stream in listener.incoming() {
        let (stream, name) = (stream?, name.clone());
        thread::spawn(move || {
            if let Err(error) = serve(stream, &name) {
                eprintln!("{error:#}");
            }
        });
    }
    Ok(())
}
