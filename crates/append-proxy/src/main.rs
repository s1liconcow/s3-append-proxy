use append_proxy::{
    router,
    tier::{Tier, TierConfig},
    AppendService, Config,
};
use clap::Parser;
use object_store::{
    aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut},
    ClientOptions, ObjectStore, RetryConfig,
};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

#[derive(Parser)]
#[command(about = "Append-only virtual objects over conditional S3 writes")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:8787")]
    listen: SocketAddr,
    #[arg(
        long,
        conflicts_with = "ssd_dir",
        help = "Stage and read appends in memory until archived"
    )]
    memory: bool,
    #[arg(long, value_name = "DIRECTORY", help = "Durable local staging on SSD")]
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
    #[arg(
        long,
        requires = "raft_peers",
        help = "Open peer routes only on this voter"
    )]
    raft_only: bool,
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "append_proxy=info".into()),
        )
        .init();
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
    let config = Config {
        prefix: args.prefix.clone(),
        max_append_bytes: args.max_append_bytes,
        max_entries: args.max_entries,
        prefetch: args.prefetch,
        ..Default::default()
    };
    // Reuse the same limits and S3 CAS implementation in both modes.
    let archive = args
        .bucket
        .as_deref()
        .map(|bucket| -> anyhow::Result<_> {
            let mut builder = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_region(&args.region)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_client_options(
                    ClientOptions::new()
                        .with_allow_http(args.allow_http)
                        .with_timeout(Duration::from_secs(10))
                        .with_connect_timeout(Duration::from_secs(5)),
                )
                .with_retry(RetryConfig {
                    max_retries: 1,
                    retry_timeout: Duration::from_secs(10),
                    ..Default::default()
                });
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
            let store: Arc<dyn ObjectStore> = Arc::new(builder.build()?);
            Ok((Arc::new(AppendService::new(store, config.clone())?), target))
        })
        .transpose()?;
    let (archive, archive_id) = match archive {
        Some((service, target)) => (Some(service), Some(target)),
        None => (None, None),
    };
    let app = if tiered {
        let mut peers = BTreeMap::new();
        for peer in &args.raft_peers {
            let (id, endpoint) = peer
                .split_once('=')
                .ok_or_else(|| anyhow::anyhow!("use ID=ORIGIN for each Raft peer"))?;
            anyhow::ensure!(
                peers.insert(id.parse()?, endpoint.to_owned()).is_none(),
                "duplicate Raft voter ID"
            );
        }
        let tier = Tier::open(
            config,
            TierConfig {
                directory: args.ssd_dir,
                node_id: args.node_id,
                peers,
                peer_token: args.raft_token,
                shards: args.raft_shards,
                state_bytes: args.local_state_bytes,
                archive_id,
            },
            archive,
        )
        .await?;
        tier.router(args.bearer_token, args.max_inflight, args.raft_only)
    } else {
        let service = archive.ok_or_else(|| {
            anyhow::anyhow!("select --memory, --ssd-dir, or configure APPEND_S3_BUCKET")
        })?;
        router(service, args.bearer_token, args.max_inflight)
    };
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!(address = %listener.local_addr()?, ephemeral = args.memory, tiered, "append proxy listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
