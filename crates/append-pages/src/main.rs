//! Create, branch, inspect and mount volumes.
use anyhow::Result;
use append_pages::{branch, create, AppendClient, Volume};
use clap::{Parser, Subcommand};
use std::{path::PathBuf, sync::Arc, time::Instant};

#[derive(Parser)]
struct Args {
    #[arg(long, env = "APPEND_ENDPOINT", default_value = "http://127.0.0.1:8787")]
    endpoint: String,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Create {
        name: String,
        /// Size in MiB, for use as a disk.
        #[arg(long, default_value_t = 0)]
        size: u64,
    },
    /// Create `name` from the latest state of `from`, or from an earlier position.
    Branch {
        from: String,
        name: String,
        #[arg(long)]
        at: Option<u64>,
    },
    Info {
        name: String,
    },
    /// Show the volume as the file `disk` in a directory, and take over from its last writer.
    #[cfg(target_os = "linux")]
    Mount {
        name: String,
        path: PathBuf,
        /// Memory for fetched and written pages, in MiB.
        #[arg(long, default_value_t = 256)]
        cache: usize,
    },
}

fn main() -> Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Runtime::new()?;
    let builder = AppendClient::builder(args.endpoint.parse()?).allow_http(true);
    let client = match std::env::var("APPEND_BEARER_TOKEN") {
        Ok(token) => builder.bearer_token(token).build()?,
        Err(_) => builder.build()?,
    };
    let open = |name: &str, exclusive, cache| {
        Volume::open(
            runtime.handle().clone(),
            client.clone(),
            name,
            exclusive,
            cache,
        )
    };
    match args.command {
        Command::Create { name, size } => {
            runtime.block_on(create(&client, &name))?;
            if size > 0 {
                let volume = open(&name, true, 0)?;
                volume.set_size(size << 20)?;
                volume.flush()?;
            }
        }
        Command::Branch { from, name, at } => {
            let at = runtime.block_on(branch(&client, &from, &name, at))?;
            println!("{name} starts at commit {at} of {from}");
        }
        Command::Info { name } => {
            let start = Instant::now();
            let volume = open(&name, false, 0)?;
            println!(
                "commits={} bytes={} open_ms={}",
                volume.position(),
                volume.size(),
                start.elapsed().as_millis()
            );
        }
        #[cfg(target_os = "linux")]
        Command::Mount { name, path, cache } => {
            let volume = Arc::new(open(&name, true, cache << 20)?);
            eprintln!("serving {name} at {}/disk", path.display());
            append_pages::disk::serve(volume.clone(), &path)?;
            volume.flush()?;
            volume.checkpoint()?;
            eprintln!(
                "commits={:?} bytes={:?} fetches={:?} fetched={:?}",
                volume.stats.commits,
                volume.stats.bytes,
                volume.stats.fetches,
                volume.stats.fetched
            );
        }
    }
    Ok(())
}
