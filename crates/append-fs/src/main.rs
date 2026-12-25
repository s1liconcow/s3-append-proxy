use anyhow::{bail, ensure, Context, Result};
use append_fs::{
    agent::{self, Agent},
    check, fuse,
    grant::GrantOptions,
    http, nfs,
    ops::Cred,
    vfs::Fs,
    volume::{self, Format, Options, Volume},
};
use append_proxy::server::{self, Embedded};
use axum::serve::ListenerExt;
use clap::{Args, Parser, Subcommand, ValueEnum};
use s3_proxy_client::append::AppendClient;
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tokio::{signal::unix, task::JoinSet};

const MIB: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(20);
const CAPACITY_GIB: u64 = 1024 * 1024;
const MAX_INODES: u64 = 10_000_000;

/// Shared filesystem stored through the append service.
#[derive(Parser)]
#[command(name = "s3afs", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Target {
    /// Origin of an append service.
    #[arg(long, env = "S3AFS_PROXY", default_value = "http://127.0.0.1:8787")]
    proxy: axum::http::Uri,
    /// Bearer token of the append service.
    #[arg(long, env = "S3AFS_PROXY_TOKEN", hide_env_values = true)]
    proxy_token: Option<String>,
    /// Permit plain HTTP to a proxy that is not on this host.
    #[arg(long)]
    allow_http: bool,
    #[arg(long, env = "S3AFS_VOLUME")]
    volume: String,
}

#[derive(Subcommand)]
enum Command {
    /// Create a volume.
    Format {
        #[command(flatten)]
        target: Target,
        /// Limit on the sum of file sizes, in GiB.
        #[arg(long, default_value_t = CAPACITY_GIB)]
        capacity_gib: u64,
        #[arg(long, default_value_t = MAX_INODES)]
        max_inodes: u64,
        /// Owner of the root directory.
        #[arg(long, default_value_t = 0)]
        uid: u32,
        #[arg(long, default_value_t = 0)]
        gid: u32,
        /// Octal permissions of the root directory.
        #[arg(long, default_value = "0755")]
        mode: String,
    },
    /// Serve a volume over any combination of interfaces.
    Serve(Box<Serve>),
    /// Print usage and journal position as JSON.
    Info {
        #[command(flatten)]
        target: Target,
    },
    /// Verify the volume's metadata.
    Check {
        #[command(flatten)]
        target: Target,
        /// Also read every file and verify its checksums.
        #[arg(long)]
        data: bool,
    },
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum AppleDouble {
    #[cfg_attr(not(target_os = "macos"), default)]
    Keep,
    #[cfg_attr(target_os = "macos", default)]
    Filter,
}

#[derive(Args)]
struct Serve {
    #[command(flatten)]
    target: Target,
    /// Mount with FUSE at this directory.
    #[arg(long, value_name = "DIRECTORY")]
    mount: Option<PathBuf>,
    /// Let other users access the FUSE mount.
    #[arg(long, requires = "mount")]
    allow_other: bool,
    /// Change what the FUSE mount allows. It ignores device files and set-user-ID bits unless
    /// `dev` and `suid` are given, because everyone with access to the volume can store them.
    #[arg(short = 'o', long, requires = "mount", value_delimiter = ',')]
    options: Vec<fuse::Flag>,
    /// Serve the preload library and C API at this Unix socket.
    #[arg(long, value_name = "PATH")]
    socket: Option<PathBuf>,
    /// Octal permissions of the socket. Callers act under their own user ID.
    #[arg(long, default_value = "0600", requires = "socket")]
    socket_mode: String,
    /// Serve the HTTP API at this address.
    #[arg(long, value_name = "ADDRESS")]
    http: Option<SocketAddr>,
    /// Bearer token that HTTP callers must send.
    #[arg(long, env = "S3AFS_HTTP_TOKEN", hide_env_values = true)]
    http_token: Option<String>,
    /// User and group IDs that HTTP requests act under.
    #[arg(long, default_value_t = 0)]
    http_uid: u32,
    #[arg(long, default_value_t = 0)]
    http_gid: u32,
    /// Serve NFSv3 over TCP at this address.
    #[arg(long, value_name = "ADDRESS")]
    nfs: Option<SocketAddr>,
    /// Listen for NFS beyond this host. NFSv3 callers choose their own user ID,
    /// so allow only trusted machines to connect.
    #[arg(long, requires = "nfs")]
    nfs_trust_network: bool,
    /// Give NFS callers with user ID 0 full access.
    #[arg(long, requires = "nfs")]
    nfs_no_root_squash: bool,
    /// What to do with the `._*` files in which macOS keeps extended attributes on
    /// mounts. `filter`, the default on macOS, does not store those with nothing
    /// but the tag that macOS puts on most new files.
    #[arg(long, value_enum, default_value_t)]
    apple_double: AppleDouble,
    /// Acknowledge writes from memory and publish them on fsync, on close or
    /// within about a second.
    #[arg(long)]
    writeback: bool,
    /// Hide changes made through other gateways for up to this long. This also
    /// lets the kernel cache pages and attributes of a FUSE mount.
    #[arg(long, default_value_t = 0)]
    max_staleness_ms: u64,
    #[arg(long, default_value_t = 256)]
    cache_mib: usize,
    /// Memory for writes that are not yet published.
    #[arg(long, default_value_t = 128)]
    dirty_mib: usize,
    /// Parallel data transfers. Keep this below the proxy's `--max-inflight`.
    #[arg(long, default_value_t = 12)]
    transfers: usize,
    /// Seconds until other gateways may release what a crashed one held.
    #[arg(long, default_value_t = 60)]
    lease_seconds: u64,
    /// While no other gateway changes the volume, check the journal only this
    /// often. Reads still see every change, but the first change through
    /// another gateway waits slightly longer than this. Zero checks before
    /// every read.
    #[arg(long, default_value_t = 25)]
    grant_ms: u64,
    /// Freshness checks within a second before asking for a grant.
    #[arg(long, default_value_t = 32, hide = true)]
    grant_probes: u32,
    /// Time without changes by others before asking for a grant.
    #[arg(long, default_value_t = 5000, hide = true)]
    grant_quiet_ms: u64,
    /// Create the volume if it does not exist. Its root directory then belongs
    /// to the user running the gateway.
    #[arg(long)]
    create: bool,
    /// Run the append service in this process instead of using the one at
    /// --proxy. Takes the options of append-proxy.
    #[arg(last = true, value_name = "APPEND_PROXY_OPTIONS")]
    append_service: Vec<String>,
}

fn octal(text: &str) -> Result<u32> {
    let mode = u32::from_str_radix(text, 8).context("permissions must be octal")?;
    ensure!(mode <= 0o7777, "permissions must be octal");
    Ok(mode)
}

impl Target {
    fn client(&self) -> Result<AppendClient> {
        let host = self.proxy.host().unwrap_or_default();
        let local = matches!(host, "127.0.0.1" | "localhost" | "[::1]");
        let mut client = AppendClient::builder(self.proxy.clone())
            .allow_http(self.allow_http || local)
            .timeout(TIMEOUT);
        if let Some(token) = &self.proxy_token {
            client = client.bearer_token(token);
        }
        Ok(client.build()?)
    }

    async fn open(&self, options: Options) -> Result<Fs> {
        self.open_with(self.client()?, options).await
    }

    async fn open_with(&self, client: AppendClient, options: Options) -> Result<Fs> {
        let volume = Volume::open(client, &self.volume, options).await?;
        Ok(Fs::new(volume))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "append_fs=info,s3afs=info,append_proxy=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse().command {
        Command::Format {
            target,
            capacity_gib,
            max_inodes,
            uid,
            gid,
            mode,
        } => {
            let bytes = capacity_gib
                .checked_mul(1 << 30)
                .filter(|bytes| (1..=i64::MAX as u64).contains(bytes))
                .context("capacity is out of range")?;
            let format = Format::new(uid, gid, octal(&mode)?, bytes, max_inodes)?;
            volume::format(target.client()?, &target.volume, &format).await?;
            println!("created volume {}", target.volume);
        }
        Command::Serve(serve) => run(*serve).await?,
        Command::Info { target } => {
            let fs = target.open(Options::default()).await?;
            let mut status = http::status(&fs).await?;
            if let Some(fields) = status.as_object_mut() {
                // Counters of this short-lived process mean nothing.
                fields.remove("gateway");
            }
            println!("{}", serde_json::to_string_pretty(&status)?);
            fs.volume.leave().await;
        }
        Command::Check { target, data } => {
            let fs = target.open(Options::default()).await?;
            let report = check::check(&fs, data).await?;
            fs.volume.leave().await;
            println!(
                "{} files, {} directories, {} symlinks, {} special files, {} bytes in {} extents, {} bytes verified",
                report.files,
                report.dirs,
                report.symlinks,
                report.special,
                report.bytes,
                report.extents,
                report.verified
            );
            for problem in &report.problems {
                eprintln!("{problem}");
            }
            ensure!(
                report.problems.is_empty(),
                "found {} problems",
                report.problems.len()
            );
        }
    }
    Ok(())
}

/// Open the append service that `options` describe, and a client that calls it directly.
async fn embed(options: &[String]) -> Result<(Embedded, AppendClient)> {
    let command = std::iter::once("append-proxy").chain(options.iter().map(String::as_str));
    let service = Embedded::open(server::Args::parse_from(command), TIMEOUT).await?;
    let client = service.client();
    Ok((service, client))
}

async fn run(serve: Serve) -> Result<()> {
    if let Err(error) = s3afs::sys::raise_file_limit() {
        tracing::warn!("could not raise the limit on open files: {error}");
    }
    ensure!(
        serve.mount.is_some()
            || serve.socket.is_some()
            || serve.http.is_some()
            || serve.nfs.is_some(),
        "choose at least one of --mount, --socket, --http and --nfs"
    );
    ensure!(
        serve
            .http_token
            .as_ref()
            .is_none_or(|token| !token.is_empty()),
        "the HTTP token must not be empty"
    );
    if let Some(address) = serve.http {
        ensure!(
            address.ip().is_loopback() || serve.http_token.is_some(),
            "an HTTP token is required when listening beyond loopback"
        );
    }
    if let Some(address) = serve.nfs {
        ensure!(
            address.ip().is_loopback() || serve.nfs_trust_network,
            "NFS beyond loopback requires --nfs-trust-network"
        );
    }
    let options = Options {
        max_staleness: Duration::from_millis(serve.max_staleness_ms),
        cache_bytes: serve.cache_mib * MIB,
        writeback: serve.writeback,
        dirty_bytes: serve.dirty_mib * MIB,
        transfers: serve.transfers,
        lease: Duration::from_secs(serve.lease_seconds),
        grant: GrantOptions {
            term: Duration::from_millis(serve.grant_ms.min(10_000)),
            probes: serve.grant_probes,
            quiet: Duration::from_millis(serve.grant_quiet_ms),
        },
        keep_tags: matches!(serve.apple_double, AppleDouble::Keep),
        ..Options::default()
    };
    // Bind everything before reporting that the gateway is ready.
    let socket_mode = octal(&serve.socket_mode)?;
    let http_listener = match serve.http {
        Some(address) => Some(
            tokio::net::TcpListener::bind(address)
                .await
                .with_context(|| format!("listen for HTTP on {address}"))?,
        ),
        None => None,
    };
    let nfs_listener = match serve.nfs {
        Some(address) => Some(nfs::listen(address).await?),
        None => None,
    };
    let mut tasks = JoinSet::new();
    // The service can also take all of its options from the environment.
    let embedded = std::env::args_os().any(|argument| argument == "--");
    let client = if !embedded {
        serve.target.client()?
    } else {
        let (service, client) = embed(&serve.append_service).await?;
        // Raft peers must reach this voter before the volume can open.
        tasks.spawn(async { service.serve().await.map_err(std::io::Error::other) });
        client
    };
    if serve.create {
        // SAFETY: these calls have no preconditions and always succeed.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let format = Format::new(uid, gid, 0o755, CAPACITY_GIB << 30, MAX_INODES)?;
        if volume::create(client.clone(), &serve.target.volume, &format).await? {
            tracing::info!("created volume {}", serve.target.volume);
        }
    }
    let fs = serve.target.open_with(client, options).await?;
    let agent = Agent::new(fs.clone());
    if let Some(path) = &serve.socket {
        let listener = agent::listen(path, socket_mode)?;
        tracing::info!("serving clients at {}", path.display());
        tasks.spawn(agent.clone().serve(listener));
    }
    if let Some(listener) = http_listener {
        tracing::info!("serving HTTP on {}", listener.local_addr()?);
        let cred = Cred::new(serve.http_uid, serve.http_gid, [].into());
        let app = http::router(agent.clone(), cred, serve.http_token);
        let listener = listener.tap_io(|tcp| {
            let _ = tcp.set_nodelay(true);
        });
        tasks.spawn(async move { axum::serve(listener, app).await });
    }
    if let Some(listener) = nfs_listener {
        tracing::info!("serving NFSv3 on {}", listener.local_addr()?);
        let server = nfs::Server::new(fs.clone(), !serve.nfs_no_root_squash)?;
        tasks.spawn(server.serve(listener));
    }
    let mut session = None;
    let (unmounted, mut ended) = tokio::sync::mpsc::channel::<()>(1);
    if let Some(path) = &serve.mount {
        let mount = fuse::Mount::spawn(
            fs.clone(),
            path,
            serve.allow_other,
            &serve.options,
            unmounted,
        )
        .with_context(|| format!("mount at {}", path.display()))?;
        tracing::info!("mounted at {}", path.display());
        if cfg!(target_os = "macos") {
            tracing::info!(
                "if programs hang on the mount, answer the macOS prompt about network volumes"
            );
        }
        session = Some(mount);
    } else {
        // Keep the channel open so that only a real unmount ends the process.
        std::mem::forget(unmounted);
    }
    println!("ready");
    let mut terminate = unix::signal(unix::SignalKind::terminate())?;
    let mut interrupt = unix::signal(unix::SignalKind::interrupt())?;
    let result = tokio::select! {
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        _ = ended.recv() => Ok(()),
        Some(outcome) = tasks.join_next() => match outcome? {
            Ok(()) => bail!("a listener stopped"),
            Err(error) => Err(error).context("a listener failed"),
        },
    };
    tasks.abort_all();
    if let Some(session) = session {
        // Unmounting waits for requests in progress, which need this runtime.
        let unmount = tokio::task::spawn_blocking(move || session.umount_and_join()).await?;
        if let Err(error) = unmount {
            tracing::warn!("could not unmount: {error}");
        }
    }
    if let Some(path) = &serve.socket {
        let _ = std::fs::remove_file(path);
    }
    let flushed = fs.volume.flush_all().await;
    fs.volume.leave().await;
    flushed.context("some buffered writes could not be published")?;
    result
}
