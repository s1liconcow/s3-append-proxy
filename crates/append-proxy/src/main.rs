use append_proxy::server;
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = server::Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "append_proxy=info".into()),
        )
        .init();
    server::run(args, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
