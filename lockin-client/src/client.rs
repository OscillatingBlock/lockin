use anyhow::Context;
use config::{Environment, File};
use lockin_proto::message::Envelope;
use serde::Deserialize;
use tokio::sync::mpsc;

use crate::{net::NetManager, session::ClientSession};

pub struct LockinClient {
    net_manager: NetManager,
    session_manager: ClientSession,
}

#[derive(Debug, Clone, Deserialize)]
struct Config {
    addresses: Vec<String>,
}

impl Config {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        Self::load_from(&path)
    }

    pub fn load_from(path: &str) -> anyhow::Result<Self> {
        // Strip a trailing .toml so both "config" and "config.toml" work.
        let stem = path.strip_suffix(".toml").unwrap_or(path);

        let config = config::Config::builder()
            .add_source(
                File::with_name(stem)
                    .format(config::FileFormat::Toml)
                    .required(true),
            )
            .build()
            .context("Failed to build configuration builder")?;
        let app_config: Config = config
            .try_deserialize()
            .context("Failed to deserialize configuration into Config struct")?;

        Ok(app_config)
    }
}

impl LockinClient {
    pub fn new(config_path: &str) -> anyhow::Result<Self> {
        // let session_manager = ClientSession::new();
        let config = Config::load(config_path).context("failed to create config")?;
        let net_manager = NetManager::new(config.addresses, 5);

        let (to_server, from_client) = mpsc::channel::<Envelope>(100);
        let (to_client, from_server) = mpsc::channel::<Envelope>(100);

        tokio::spawn(async move {
            net_manager.run(from_client, to_client);
        });

        // let session_manager = ClientSession::run();
        unimplemented!()
    }

    pub fn connect(config_path: &str) -> Self {
        unimplemented!()
    }
}
