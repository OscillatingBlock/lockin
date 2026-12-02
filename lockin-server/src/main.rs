use std::{env, sync::Arc};

use anyhow::Context;
use lockin_core::state_machine::LockinStateMachine;
use lockin_server::{
    config::Config,
    net::{NetToServer, NetworkManager, ServerToNet},
    server::LockinServer,
};
use tokio::sync::mpsc;
use tracing::info;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv()?;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    let state_machine = LockinStateMachine::new();
    let state_machine = Arc::new(state_machine);

    info!("loading RAFT_CONFIG_PATH env variable");
    let config_path = env::var("LOCKIN_SERVER_CONFIG_PATH")
        .context("failed to load LOCKIN_SERVER_CONFIG_PATH env variable")?;

    info!("loading Lockin server config");
    let config =
        Config::load_from(config_path.as_str()).context("failed to load lockin server config")?;

    info!("starting RAFT SERVER");
    let raft_node =
        mini_raft::server::Server::start(config.raft_config(), state_machine.clone()).await?;
    info!("RAFT SERVER running");

    let (to_net, from_server) = mpsc::channel::<ServerToNet>(100);
    let (to_server, from_net) = mpsc::channel::<NetToServer>(100);

    let net_manager = NetworkManager::new(to_server, config.client_listener_address());

    info!("starting net manager");
    let net_manager_join_handle = tokio::spawn(async move { net_manager.run(from_server).await });

    let server = LockinServer::new(state_machine, Arc::new(raft_node), to_net);
    let server = Arc::new(server);

    info!("Starting lockin server");
    server.start(from_net).await?;

    net_manager_join_handle
        .await
        .context("failure while running net manager")?
        .context("net manager loop panic")?;

    Ok(())
}
