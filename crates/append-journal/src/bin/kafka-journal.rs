//! Private pipe transport between one gateway JVM and its fenced journal cursor.
use anyhow::{ensure, Context, Result};
use append_journal::Journal;
use clap::Parser;
use s3_proxy_client::append::AppendClient;
use std::io::{self, BufReader, BufWriter, Read, Write};

#[derive(Parser)]
struct Args {
    #[arg(long, required = true)]
    endpoint: Vec<http::Uri>,
    #[arg(long)]
    name: String,
    #[arg(long)]
    create: bool,
    /// Export the verified framed stream without taking ownership.
    #[arg(long, conflicts_with = "create")]
    replay_only: bool,
    #[arg(long)]
    allow_http: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut clients = Vec::new();
    for endpoint in args.endpoint {
        let mut builder = AppendClient::builder(endpoint).allow_http(args.allow_http);
        if let Ok(token) = std::env::var("APPEND_BEARER_TOKEN") {
            builder = builder.bearer_token(token);
        }
        clients.push(builder.build()?);
    }
    let mut journal = Journal::new(clients, "kafka/gateway/v1", &args.name)?;
    let exists = journal.exists().await?;
    let mut output = BufWriter::new(io::stdout().lock());
    if args.create {
        // The first bootstrap group will CAS offset zero, even if two creators race.
        ensure!(!exists, "gateway journal already exists");
    } else {
        ensure!(
            exists,
            "gateway journal does not exist; initialize with --create"
        );
        journal.recover(&mut output).await?;
    }
    output.write_all(&0_u32.to_be_bytes())?;
    output.flush()?;
    if args.replay_only {
        return Ok(());
    }
    let mut input = BufReader::new(io::stdin().lock());
    if !args.create {
        let mut accept = [0];
        input.read_exact(&mut accept)?;
        ensure!(accept == [0xa1], "expected validated Kafka bootstrap");
        journal.claim().await?;
        output.write_all(&[1])?;
        output.flush()?;
    }
    let mut frame = Vec::new();
    loop {
        let mut header = [0; 4];
        if input.read(&mut header[..1])? == 0 {
            return Ok(());
        }
        input.read_exact(&mut header[1..])?;
        let len = u32::from_be_bytes(header) as usize;
        ensure!(
            (1..=128 * 1024 * 1024).contains(&len),
            "invalid gateway group length"
        );
        frame.resize(4 + len, 0);
        frame[..4].copy_from_slice(&header);
        input.read_exact(&mut frame[4..])?;
        journal
            .commit(&frame)
            .await
            .context("gateway group commit")?;
        output.write_all(&[1])?;
        output.flush()?;
    }
}
