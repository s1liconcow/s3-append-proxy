//! Branch, restore, delete and maintain SQLite databases in the append service.
use anyhow::{bail, Context, Result};
use append_sqlite::{
    branch, delete, info, maintain, AppendClient, At, Coordinator, Options, Report,
};
use clap::{builder::BoolishValueParser, Parser, Subcommand};
use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;

/// Branch, restore, delete and maintain SQLite databases in the append service.
#[derive(Parser)]
struct Args {
    /// Origin of the append service.
    #[arg(long, env = "APPEND_ENDPOINT", default_value = "http://127.0.0.1:8787")]
    endpoint: String,
    /// Permit unencrypted requests to another host.
    #[arg(long, env = "APPEND_ALLOW_HTTP", value_parser = BoolishValueParser::new())]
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
    /// Coordinate databases, so that many hosts can write to them fast. Clients find it by
    /// themselves, and go on without it if it stops. Stop it with SIGINT or SIGTERM.
    Serve {
        #[arg(required = true)]
        names: Vec<String>,
        #[arg(long, default_value = "127.0.0.1:8790")]
        listen: SocketAddr,
        /// Address at which other hosts reach this one. [default: http://LISTEN]
        #[arg(long)]
        url: Option<String>,
        /// Hosts that cannot reach the coordinator wait up to this long before they commit.
        #[arg(long, value_parser = append_sqlite::duration, default_value = "5s")]
        lease: Duration,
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

/// Wait for a request to stop.
async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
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
            println!("last commit: {}", info.hlc);
            if let Some(url) = info.coordinator {
                println!("coordinator: {url}");
            }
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
        Command::Serve {
            names,
            listen,
            url,
            lease,
        } => {
            if url.is_none() && listen.ip().is_unspecified() {
                bail!("give the address at which other hosts reach this one with --url");
            }
            let token = std::env::var("APPEND_BEARER_TOKEN").ok();
            if token.is_none() && !listen.ip().is_loopback() {
                bail!("set APPEND_BEARER_TOKEN to listen for other hosts");
            }
            let listener = TcpListener::bind(listen).await?;
            let url = url.unwrap_or(format!("http://{}", listener.local_addr()?));
            println!("listening on {url}");
            let coordinator = Coordinator {
                url,
                lease,
                token,
                options: Options::from_env()?,
            };
            coordinator.run(client, &names, listener, stopped()).await?;
        }
        Command::Delete { name } => show(&name, &delete(&client, &name).await?),
    }
    Ok(())
}
