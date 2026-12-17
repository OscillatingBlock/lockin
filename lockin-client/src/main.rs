use anyhow::Context;
use lockin_client::{client::LockinClient, config};
use tracing::info;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    let config =
        config::LockinClientConfig::load("client-config.toml").context("failed to load config")?;

    let mut client = LockinClient::new(config);

    let state_watcher = client
        .connect()
        .await
        .context("failed to connect to client")?;

    info!("client connected; waiting for Ctrl+C");
    tokio::signal::ctrl_c().await?;

    let _ = state_watcher;
    Ok(())
}
