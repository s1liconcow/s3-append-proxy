//! Private pipe transport between one gateway JVM and its fenced journal cursor.
use anyhow::{ensure, Context, Result};
use append_journal::{Checkpoint, Group, Journal};
use append_proxy::{
    server::{self, Embedded},
    tier,
};
use clap::Parser;
use futures::future::Either;
use s3_proxy_client::append::{AppendClient, Error};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Write},
    path::PathBuf,
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    time::Instant,
};

/// Set in the length of a group if another one follows at once.
const FOLLOWED: u32 = 1 << 31;
const TIMEOUT: Duration = Duration::from_secs(30);
/// Longest wait at startup for the Raft peers of a service in this process.
const ELECTION: Duration = Duration::from_secs(30);

#[derive(Parser)]
struct Args {
    #[arg(long, required_unless_present = "append_service")]
    endpoint: Vec<http::Uri>,
    #[arg(long)]
    name: String,
    #[arg(long)]
    create: bool,
    /// Export the verified framed stream without taking ownership.
    #[arg(long, conflicts_with = "create")]
    replay_only: bool,
    /// Private projection file created by the gateway after successful replay.
    #[arg(long, conflicts_with_all = ["create", "replay_only", "collect"])]
    checkpoint_file: Option<PathBuf>,
    /// Reclaim history covered by the latest verified checkpoint.
    #[arg(long, conflicts_with_all = ["create", "replay_only"])]
    collect: bool,
    #[arg(long)]
    allow_http: bool,
    /// Run the append service in this process, with these options of append-proxy.
    #[arg(
        last = true,
        value_name = "APPEND_PROXY_OPTIONS",
        conflicts_with = "endpoint"
    )]
    append_service: Vec<String>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let (runtime, clients) = if args.append_service.is_empty() {
        let runtime = Builder::new_current_thread().enable_all().build()?;
        (runtime, connect(&args)?)
    } else {
        open_service(&args.append_service)?
    };
    let result = runtime.block_on(run(args, clients));
    // An exit must not wait for a drain. The next start resumes it.
    runtime.shutdown_background();
    result
}

fn connect(args: &Args) -> Result<Vec<AppendClient>> {
    let mut clients = Vec::new();
    for endpoint in &args.endpoint {
        let mut builder = AppendClient::builder(endpoint.clone()).allow_http(args.allow_http);
        if let Ok(token) = std::env::var("APPEND_BEARER_TOKEN") {
            builder = builder.bearer_token(token);
        }
        clients.push(builder.build()?);
    }
    Ok(clients)
}

/// Other processes can use the service at its listen address.
fn open_service(options: &[String]) -> Result<(Runtime, Vec<AppendClient>)> {
    let command = std::iter::once("append-proxy").chain(options.iter().map(String::as_str));
    let options = server::Args::parse_from(command);
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "append_proxy=info".into()),
        )
        .with_writer(io::stderr)
        .init();
    let runtime = Builder::new_multi_thread().enable_all().build()?;
    let service = runtime.block_on(Embedded::open(options, TIMEOUT))?;
    let client = service.client();
    runtime.spawn(async {
        if let Err(error) = service.serve().await {
            tracing::error!("the append service stopped listening: {error:#}");
        }
    });
    // The gateway waits for each commit, so this thread can also be the one that syncs.
    tier::wait_here();
    Ok((runtime, vec![client]))
}

/// The first request to the service. Raft voters answer only once enough of
/// them have started.
async fn latest_checkpoint(journal: &mut Journal, wait: Duration) -> Result<Option<Checkpoint>> {
    let limit = Instant::now() + wait;
    loop {
        match journal.latest_checkpoint().await {
            Err(error)
                if Instant::now() < limit
                    && matches!(error.downcast_ref::<Error>(),
                        Some(Error::Status(status)) if status.as_u16() == 503) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

async fn run(args: Args, clients: Vec<AppendClient>) -> Result<()> {
    let mut journal = Journal::new(clients, "kafka/gateway/v1", &args.name)?;
    let wait = if args.append_service.is_empty() {
        Duration::ZERO
    } else {
        ELECTION
    };
    let checkpoint = latest_checkpoint(&mut journal, wait).await?;
    if args.collect {
        let checkpoint = checkpoint
            .as_ref()
            .context("create a Kafka checkpoint before collection")?;
        let retired = journal.collect_history(checkpoint).await?;
        println!("Retired {retired} obsolete journal objects");
        return Ok(());
    }
    let exists = checkpoint.is_some() || journal.exists().await?;
    let mut output = BufWriter::new(io::stdout().lock());
    if args.create {
        ensure!(checkpoint.is_none(), "gateway journal already exists");
        if exists {
            journal.resume_creation().await?;
        }
    } else {
        ensure!(
            exists,
            "gateway journal does not exist; initialize with --create"
        );
        if let Some(checkpoint) = &checkpoint {
            journal.restore_checkpoint(checkpoint, &mut output).await?;
        }
        journal.recover(&mut output).await?;
    }
    output.write_all(&0_u32.to_be_bytes())?;
    output.flush()?;
    if args.replay_only {
        return Ok(());
    }
    let mut input = BufReader::new(io::stdin());
    if !args.create {
        let mut accept = [0];
        input.read_exact(&mut accept)?;
        ensure!(accept == [0xa1], "expected validated Kafka bootstrap");
        if let Some(file) = args.checkpoint_file {
            journal
                .publish_checkpoint(checkpoint.as_ref(), File::open(file)?)
                .await?;
            output.write_all(&[1])?;
            output.flush()?;
            return Ok(());
        }
        journal.claim().await?;
        output.write_all(&[1])?;
        output.flush()?;
    }
    let mut next = read_group(input)?;
    while let Some((group, followed, rest)) = next {
        let reading = if followed {
            // Receive and hash the next group while this one commits.
            Either::Left(tokio::task::spawn_blocking(|| read_group(rest)))
        } else {
            Either::Right(rest)
        };
        journal
            .commit_group(group)
            .await
            .context("gateway group commit")?;
        output.write_all(&[1])?;
        output.flush()?;
        next = match reading {
            Either::Left(reading) => reading.await??,
            Either::Right(input) => read_group(input)?,
        };
    }
    Ok(())
}

type Input = BufReader<io::Stdin>;

/// Read a group and whether the gateway sends another one before it waits for
/// the receipt. Returns nothing at the end of the input.
fn read_group(mut input: Input) -> Result<Option<(Group, bool, Input)>> {
    let mut header = [0; 4];
    if input.read(&mut header[..1])? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut header[1..])?;
    let word = u32::from_be_bytes(header);
    let length = word & !FOLLOWED;
    ensure!(
        (1..=128 * 1024 * 1024).contains(&length),
        "invalid gateway group length"
    );
    let group = Group::read(&length.to_be_bytes(), 4 + length as usize, &mut input)?;
    Ok(Some((group, word != length, input)))
}
