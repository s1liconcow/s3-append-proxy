//! Branch, restore, delete and maintain SQLite databases in the append service.
use anyhow::{bail, Context, Result};
use append_sqlite::{branch, delete, info, maintain, AppendClient, At, Report};
use clap::{Parser, Subcommand};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Branch, restore, delete and maintain SQLite databases in the append service.
#[derive(Parser)]
struct Args {
    /// Origin of the append service.
    #[arg(long, env = "APPEND_ENDPOINT", default_value = "http://127.0.0.1:8787")]
    endpoint: String,
    /// Permit unencrypted requests to another host.
    #[arg(long, env = "APPEND_ALLOW_HTTP")]
    allow_http: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show the position, size and stored bytes of a database.
    Info { name: String },
    /// Create a database with the present or earlier contents of another.
    Branch {
        from: String,
        name: String,
        /// Take the contents after this many commits.
        #[arg(long, conflicts_with = "ago")]
        at: Option<u64>,
        /// Take the contents from this long ago, such as 90s, 10m, 24h or 7d.
        #[arg(long, value_parser = append_sqlite::duration)]
        ago: Option<Duration>,
    },
    /// Store a checkpoint, compact, and remove data that was replaced before `--keep`.
    Maintain {
        #[arg(required = true)]
        names: Vec<String>,
        #[arg(long, value_parser = append_sqlite::duration, default_value = "24h")]
        keep: Duration,
    },
    /// Delete a database for good. Branches of it stay. Its name cannot be used again.
    Delete { name: String },
}

fn show(name: &str, report: &Report) {
    println!(
        "{name}: moved {} bytes, removed {} objects, history starts at commit {}",
        report.moved, report.removed, report.floor
    );
    if report.unsupported {
        eprintln!("{name}: nothing can be removed. Start the append service with --allow-retire");
    }
    if report.postponed {
        eprintln!("{name}: nothing was removed because a branch is being created. Try again");
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let local = append_sqlite::is_local(&args.endpoint);
    let mut client = AppendClient::builder(args.endpoint.parse().context("endpoint")?)
        .allow_http(args.allow_http || local);
    if let Ok(token) = std::env::var("APPEND_BEARER_TOKEN") {
        client = client.bearer_token(token);
    }
    let client = client.build()?;
    match args.command {
        Command::Info { name } => {
            let info = info(&client, &name).await?;
            println!("commits: {}", info.position);
            println!("history starts at commit: {}", info.floor);
            println!("size: {} bytes", info.size);
            println!("stored: {} bytes in {} objects", info.stored, info.objects);
        }
        Command::Branch {
            from,
            name,
            at,
            ago,
        } => {
            let at = match (at, ago) {
                (Some(position), _) => At::Commit(position),
                (_, Some(ago)) => {
                    let time = SystemTime::now().duration_since(UNIX_EPOCH)?;
                    At::Time(time.saturating_sub(ago).as_millis() as u64)
                }
                _ => At::Latest,
            };
            let position = branch(&client, &from, &name, at).await?;
            println!("{name} starts from commit {position} of {from}");
        }
        Command::Maintain { names, keep } => {
            let mut failed = 0;
            for name in names {
                match maintain(&client, &name, keep).await {
                    Ok(report) => show(&name, &report),
                    Err(error) => {
                        eprintln!("{name}: {error:#}");
                        failed += 1;
                    }
                }
            }
            if failed > 0 {
                bail!("maintenance of {failed} databases failed");
            }
        }
        Command::Delete { name } => show(&name, &delete(&client, &name).await?),
    }
    Ok(())
}
