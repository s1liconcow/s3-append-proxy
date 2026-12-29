//! The append service of the `append-proxy` binary, for processes that run it themselves.
use crate::{
    prepare, router_with_retirement, s3,
    tier::{Tier, TierConfig},
    turns::{self, Side, Turns},
    wal::{Options as WalOptions, Wal},
    AppendService, Backend, Config, ProxyError,
};
use anyhow::Context;
use axum::{
    body::Body,
    http::{Request, Response, StatusCode},
    middleware::from_fn_with_state,
    serve::ListenerExt,
    Router,
};
use bytes::Bytes;
use clap::{
    builder::{PathBufValueParser, TypedValueParser},
    Parser,
};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt};
use object_store::{
    aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut},
    gcp::GoogleCloudStorageBuilder,
    ClientOptions, ObjectStore, RetryConfig,
};
use s3_proxy_client::append::{self, AppendClient, LocalFuture, LocalService};
use std::{
    collections::BTreeMap, future::Future, net::SocketAddr, ops::Range, path::PathBuf, sync::Arc,
    time::Duration,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

/// Command line options of `append-proxy`. Most can also be set in the environment.
#[derive(Parser)]
#[command(
    name = "append-proxy",
    about = "S3 REST gateway and append-only object proxy"
)]
pub struct Args {
    #[arg(
        long,
        env = "APPEND_S3_API_UPSTREAM",
        value_name = "ORIGIN",
        help = "Serve the native S3 REST API and forward to this origin"
    )]
    s3_api_upstream: Option<axum::http::Uri>,
    #[arg(
        long,
        env = "APPEND_S3_API_ACCESS_KEY_ID",
        requires = "s3_api_upstream",
        requires = "s3_api_secret"
    )]
    s3_api_key: Option<String>,
    #[arg(
        long,
        env = "APPEND_S3_API_SECRET_ACCESS_KEY",
        hide_env_values = true,
        requires = "s3_api_upstream",
        requires = "s3_api_key"
    )]
    s3_api_secret: Option<String>,
    #[arg(
        long,
        env = "APPEND_S3_CACHE_TTL_MS",
        default_value_t = 0,
        requires = "s3_api_upstream",
        help = "Reuse authenticated S3 read responses for up to this many milliseconds"
    )]
    s3_cache_ttl_ms: u32,
    #[arg(
        long,
        env = "APPEND_S3_WRITEBACK_BUCKET",
        value_name = "BUCKET",
        requires = "s3_api_upstream",
        requires = "ssd_dir",
        requires = "s3_api_key",
        help = "Acknowledge eligible PUTs to this unversioned bucket after durable SSD staging"
    )]
    s3_writeback_bucket: Option<String>,
    #[arg(long, default_value = "127.0.0.1:8787")]
    listen: SocketAddr,
    #[arg(
        long,
        conflicts_with = "ssd_dir",
        help = "Stage and read appends in memory until archived"
    )]
    memory: bool,
    // Redis changes its working directory before the service opens.
    #[arg(long, value_name = "DIRECTORY", help = "Durable local staging on SSD",
        value_parser = PathBufValueParser::new().try_map(std::path::absolute))]
    ssd_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 1)]
    node_id: u64,
    #[arg(long, value_delimiter = ',', value_name = "ID=ORIGIN")]
    raft_peers: Vec<String>,
    #[arg(long, env = "APPEND_RAFT_TOKEN", hide_env_values = true)]
    raft_token: Option<String>,
    #[arg(long, default_value_t = 4)]
    raft_shards: usize,
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    local_state_bytes: usize,
    #[arg(long, env = "APPEND_DRAIN_BATCH_BYTES", default_value_t = 8 * 1024 * 1024,
        help = "Max payload bytes per append drain batch (0 disables packing)")]
    drain_batch_bytes: usize,
    #[arg(
        long,
        env = "APPEND_DRAIN_BATCH_RECORDS",
        default_value_t = 64,
        help = "Max records per append drain batch"
    )]
    drain_batch_records: usize,
    #[arg(
        long,
        requires = "raft_peers",
        help = "Open peer routes only on this voter"
    )]
    raft_only: bool,
    /// Group unrelated keys in a shared S3 write-ahead log per shard.
    #[arg(long, env="APPEND_SHARED_WAL", requires="bucket", conflicts_with_all=["memory","s3_api_upstream","flat_manifests","allow_retire","collect_segments"])]
    shared_wal: bool,
    /// Group commit interval. Zero drains only already queued requests.
    #[arg(long, default_value_t = 5, requires = "shared_wal")]
    wal_flush_ms: u64,
    /// Maximum size of the inline WAL tail. Zero stores every batch externally.
    #[arg(long, default_value_t = 16384, requires = "shared_wal")]
    wal_inline_bytes: usize,
    /// Largest group committed inside the root write. Its block follows in the background.
    #[arg(long, default_value_t = 1048576, requires = "shared_wal")]
    wal_commit_bytes: usize,
    /// Use one shard by default in S3-only mode. SSD mode follows --raft-shards.
    #[arg(
        long,
        default_value_t = 1,
        requires = "shared_wal",
        conflicts_with = "ssd_dir"
    )]
    wal_shards: usize,
    #[arg(long, default_value_t = 64, requires = "shared_wal")]
    wal_compact_after: usize,
    #[arg(long, default_value_t = 5000, requires = "shared_wal")]
    wal_maintenance_ms: u64,
    /// Keep the last N records and receipts per object. Zero retains everything.
    #[arg(
        long,
        default_value_t = 0,
        requires = "shared_wal",
        conflicts_with = "ssd_dir"
    )]
    wal_retain_records: usize,
    /// S3 bucket name, or gs://NAME for Google Cloud Storage.
    #[arg(long, env = "APPEND_S3_BUCKET")]
    bucket: Option<String>,
    #[arg(long, env = "APPEND_S3_ENDPOINT")]
    endpoint: Option<String>,
    #[arg(long, env = "AWS_REGION", default_value = "us-east-1")]
    region: String,
    #[arg(long, env = "APPEND_PREFIX", default_value = "verify-local-append")]
    prefix: String,
    #[arg(long, env = "APPEND_BEARER_TOKEN", hide_env_values = true)]
    bearer_token: Option<String>,
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    max_append_bytes: usize,
    #[arg(long, default_value_t = 4096)]
    max_entries: usize,
    /// Keep v1 roots during a rolling upgrade. Paged roots stay paged.
    #[arg(
        long,
        env = "APPEND_FLAT_MANIFESTS",
        conflicts_with = "s3_api_upstream"
    )]
    flat_manifests: bool,
    /// Enable permanent conditional retirement of append objects through DELETE.
    #[arg(long, conflicts_with = "s3_api_upstream")]
    allow_retire: bool,
    /// Report unreferenced S3 segments in this append prefix, then exit.
    #[arg(long, requires = "bucket", conflicts_with_all = ["memory", "ssd_dir", "s3_api_upstream"])]
    collect_segments: bool,
    /// Delete the reported segments. Stop all readers, writers and drains for the prefix first.
    #[arg(long, requires = "collect_segments")]
    apply_offline: bool,
    /// Check the bucket's conditional writes, bind --ssd-dir to this node and prefix, then exit.
    /// Fails if the node ran before with another disk. Use before each start of a deployed node.
    #[arg(long, requires = "bucket", conflicts_with_all = ["memory", "s3_api_upstream", "collect_segments"])]
    prepare: bool,
    #[arg(long, default_value_t = 4)]
    prefetch: usize,
    #[arg(long, default_value_t = 16)]
    max_inflight: usize,
    #[arg(
        long,
        help = "Permit an explicitly configured HTTP S3 endpoint for local testing"
    )]
    allow_http: bool,
}

/// Run `append-proxy` until `stop` ends.
pub async fn run(
    args: Args,
    stop: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    if args.collect_segments {
        let config = append_config(&args);
        let (archive, _) = open_archive(&args, &config)?.expect("clap requires a bucket");
        println!(
            "{}",
            serde_json::to_string(&archive.collect_offline(args.apply_offline).await?)?
        );
        return Ok(());
    }
    if args.prepare {
        let config = append_config(&args);
        let (archive, _) = open_archive(&args, &config)?.expect("clap requires a bucket");
        prepare::probe(&archive).await?;
        if let Some(directory) = &args.ssd_dir {
            let node = prepare::Node {
                directory,
                id: args.node_id,
                peers: &peers(&args.raft_peers)?,
                shards: args.raft_shards,
            };
            prepare::claim(&archive, node).await?;
        }
        return Ok(());
    }
    let listen = args.listen;
    let app = match args.s3_api_upstream.clone() {
        Some(upstream) => {
            anyhow::ensure!(
                args.raft_peers.is_empty() && !args.raft_only,
                "native S3 mode uses upstream S3 consistency and independent local caches"
            );
            let storage = match (args.memory, args.ssd_dir) {
                (true, _) => Some(s3::StorageTier::Memory),
                (false, Some(directory)) => Some(s3::StorageTier::Ssd(directory)),
                (false, None) => None,
            };
            s3::router_with_options(
                s3::GatewayConfig {
                    upstream,
                    region: args.region,
                    frontend_credentials: args.s3_api_key.zip(args.s3_api_secret),
                    storage,
                    local_bytes: args.local_state_bytes,
                    max_inflight: args.max_inflight,
                    allow_http: args.allow_http,
                },
                s3::GatewayOptions {
                    cache_ttl: Duration::from_millis(args.s3_cache_ttl_ms.into()),
                    writeback_bucket: args.s3_writeback_bucket,
                },
            )
            .await?
        }
        None => append_router(args).await?.1,
    };
    serve(TcpListener::bind(listen).await?, app, stop).await
}

async fn serve(
    listener: TcpListener,
    app: Router,
    stop: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    tracing::info!(address = %listener.local_addr()?, "S3 append proxy listening");
    // Without this, a response sent in two segments can wait 40 ms for the
    // client's delayed acknowledgment.
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, app)
        .with_graceful_shutdown(stop)
        .await?;
    Ok(())
}

/// An append service for the process that opened it, and for others over HTTP.
pub struct Embedded {
    router: Router,
    listener: TcpListener,
    client: AppendClient,
}

/// Serves the client in this process. The limit on requests in progress is for
/// the others, since this client already holds its payloads in memory.
struct Local {
    backend: Backend,
    router: Router,
    turns: Arc<Turns>,
}

impl LocalService for Local {
    fn request(
        &self,
        request: Request<UnsyncBoxBody<Bytes, axum::BoxError>>,
    ) -> LocalFuture<'static, Result<Response<Bytes>, append::Error>> {
        let response = self.router.clone().oneshot(request.map(Body::new));
        Box::pin(async {
            let (parts, body) = response
                .await
                .unwrap_or_else(|never| match never {})
                .into_parts();
            let body = body.collect().await.map_err(|_| append::Error::Response)?;
            Ok(Response::from_parts(parts, body.to_bytes()))
        })
    }

    fn serves(&self, key: &str) -> bool {
        match &self.backend {
            Backend::Tiered(tier) => tier.target(key).is_ok_and(|other| other.is_none()),
            _ => true,
        }
    }

    fn append<'a>(
        &'a self,
        key: &'a str,
        request_id: &'a str,
        payload: Bytes,
        expected_offset: Option<u64>,
    ) -> LocalFuture<'a, Result<append::AppendReply, StatusCode>> {
        Box::pin(async move {
            self.turns.give(key, Side::Here).await;
            let append = (self.backend).append(key, request_id, payload, expected_offset);
            let reply = append.await.map_err(status);
            match &reply {
                Ok(_) => self.turns.landed(key, Side::Here),
                Err(StatusCode::CONFLICT) => self.turns.refused(key, Side::Here),
                Err(_) => {}
            }
            let reply = reply?;
            Ok(append::AppendReply {
                receipt: reply.receipt,
                replayed: reply.replayed,
                refused: Vec::new(),
            })
        })
    }

    fn length<'a>(&'a self, key: &'a str) -> LocalFuture<'a, Result<u64, StatusCode>> {
        Box::pin(async move {
            let pinned = self.backend.pin(key, None, true).await.map_err(status)?;
            Ok(pinned.length())
        })
    }

    fn read<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalFuture<'a, Result<Bytes, StatusCode>> {
        Box::pin(async move {
            let range = format!("bytes={}-{}", range.start, range.end - 1);
            let pinned = self.backend.pin(key, Some(&range), false);
            let pinned = pinned.await.map_err(status)?;
            let read = pinned.read(key, Some(&range), String::new());
            let read = read.await.map_err(status)?;
            let body = Body::from_stream(read.stream);
            let body = body.collect().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
            Ok(body.to_bytes())
        })
    }
}

fn status(error: ProxyError) -> StatusCode {
    error.code().0
}

impl Embedded {
    /// Bind the address and open the storage. `timeout` limits each request of
    /// the client in this process.
    pub async fn open(args: Args, timeout: Duration) -> anyhow::Result<Self> {
        anyhow::ensure!(
            args.s3_api_upstream.is_none()
                && !args.raft_only
                && !args.collect_segments
                && !args.prepare,
            "--s3-api-upstream, --raft-only, --collect-segments and --prepare need a separate append-proxy"
        );
        let listener = TcpListener::bind(args.listen)
            .await
            .with_context(|| format!("listen for the append service on {}", args.listen))?;
        let mut client = AppendClient::builder("http://localhost".parse()?).allow_http(true);
        if let Some(token) = &args.bearer_token {
            client = client.bearer_token(token);
        }
        let (backend, router) = append_router(args).await?;
        let turns = Arc::<Turns>::default();
        let local = Local {
            backend,
            router: router.clone(),
            turns: turns.clone(),
        };
        Ok(Self {
            router: router.layer(from_fn_with_state(turns, turns::observe)),
            listener,
            client: client.timeout(timeout).build_local(Arc::new(local))?,
        })
    }

    /// Calls the service without a connection.
    pub fn client(&self) -> AppendClient {
        self.client.clone()
    }

    /// Serve other processes at the address.
    pub async fn serve(self) -> anyhow::Result<()> {
        serve(self.listener, self.router, std::future::pending()).await
    }
}

async fn append_router(args: Args) -> anyhow::Result<(Backend, Router)> {
    anyhow::ensure!(
        args.raft_only
            || args.listen.ip().is_loopback()
            || args.bearer_token.as_ref().is_some_and(|s| !s.is_empty()),
        "a bearer token is required when binding beyond loopback"
    );
    anyhow::ensure!(
        args.max_inflight > 0 && args.max_inflight <= 1024,
        "max-inflight must be 1-1024"
    );
    anyhow::ensure!(
        args.bearer_token.as_ref().is_none_or(|s| !s.is_empty()),
        "bearer token must not be empty"
    );
    let tiered = args.memory || args.ssd_dir.is_some();
    anyhow::ensure!(
        tiered || args.raft_peers.is_empty(),
        "Raft requires --ssd-dir"
    );
    let config = append_config(&args);
    let archive = open_archive(&args, &config)?;
    let (archive, archive_id) = match archive {
        Some((service, target)) => (Some(service), Some(target)),
        None => (None, None),
    };
    let wal = if args.shared_wal {
        Some(
            Wal::open(
                archive.clone().expect("bucket required"),
                WalOptions {
                    shards: if tiered {
                        args.raft_shards
                    } else {
                        args.wal_shards
                    },
                    flush: Duration::from_millis(args.wal_flush_ms),
                    compact_after: args.wal_compact_after,
                    inline_bytes: args.wal_inline_bytes,
                    commit_bytes: args.wal_commit_bytes,
                    maintenance_interval: Duration::from_millis(args.wal_maintenance_ms),
                    retain_records: args.wal_retain_records,
                },
            )
            .await?,
        )
    } else {
        None
    };
    if tiered {
        let peers = peers(&args.raft_peers)?;
        let tier = Tier::open_with_wal(
            config,
            TierConfig {
                directory: args.ssd_dir,
                node_id: args.node_id,
                peers,
                peer_token: args.raft_token,
                shards: args.raft_shards,
                state_bytes: args.local_state_bytes,
                drain_batch_bytes: args.drain_batch_bytes,
                drain_batch_records: args.drain_batch_records,
                archive_id,
            },
            archive,
            wal,
        )
        .await?;
        let router = tier.clone().router_with_retirement(
            args.bearer_token,
            args.max_inflight,
            args.raft_only,
            args.allow_retire,
        );
        Ok((Backend::Tiered(tier), router))
    } else {
        if let Some(wal) = wal {
            let router = wal.clone().router(args.bearer_token, args.max_inflight);
            return Ok((Backend::Wal(wal), router));
        }
        let service = archive.ok_or_else(|| {
            anyhow::anyhow!("select --memory, --ssd-dir, or configure APPEND_S3_BUCKET")
        })?;
        let router = router_with_retirement(
            service.clone(),
            args.bearer_token,
            args.max_inflight,
            args.allow_retire,
        );
        Ok((Backend::Direct(service), router))
    }
}

fn peers(arguments: &[String]) -> anyhow::Result<BTreeMap<u64, String>> {
    let mut peers = BTreeMap::new();
    for peer in arguments {
        let (id, endpoint) = peer
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("use ID=ORIGIN for each Raft peer"))?;
        anyhow::ensure!(
            peers.insert(id.parse()?, endpoint.to_owned()).is_none(),
            "duplicate Raft voter ID"
        );
    }
    Ok(peers)
}

fn append_config(args: &Args) -> Config {
    Config {
        prefix: args.prefix.clone(),
        max_append_bytes: args.max_append_bytes,
        max_entries: args.max_entries,
        prefetch: args.prefetch,
        ..Default::default()
    }
}

fn open_archive(
    args: &Args,
    config: &Config,
) -> anyhow::Result<Option<(Arc<AppendService>, String)>> {
    let Some(bucket) = args.bucket.as_deref() else {
        return Ok(None);
    };
    let client = ClientOptions::new()
        .with_allow_http(args.allow_http)
        .with_timeout(Duration::from_secs(10))
        .with_connect_timeout(Duration::from_secs(5));
    let retry = RetryConfig {
        max_retries: 1,
        retry_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let (store, target): (Arc<dyn ObjectStore>, String) =
        if let Some(bucket) = bucket.strip_prefix("gs://") {
            // The XML API that serves S3 clients only accepts conditions on
            // generations for writes, so this needs the native client.
            anyhow::ensure!(
                args.endpoint.is_none(),
                "--endpoint applies to S3 buckets, not to gs:// buckets"
            );
            let store = GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(bucket)
                .with_client_options(client)
                .with_retry(retry)
                .build()?;
            let target = serde_json::to_string(&("gs", bucket, &args.prefix))?;
            (Arc::new(store), target)
        } else {
            let mut builder = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_region(&args.region)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_client_options(client)
                .with_retry(retry);
            if let Some(endpoint) = &args.endpoint {
                builder = builder
                    .with_endpoint(endpoint)
                    .with_virtual_hosted_style_request(false);
            }
            let target = serde_json::to_string(&(
                bucket,
                &args.region,
                builder.get_config_value(&AmazonS3ConfigKey::Endpoint),
                builder.get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest),
                &args.prefix,
            ))?;
            (Arc::new(builder.build()?), target)
        };
    let service =
        AppendService::new(store, config.clone())?.with_flat_manifests(args.flat_manifests);
    Ok(Some((Arc::new(service), target)))
}
