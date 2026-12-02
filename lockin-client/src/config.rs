use std::time::Duration;

use anyhow::Context;
use config::File;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct LockinClientConfig {
    pub addresses: Vec<String>,
    pub session_config: SessionConfig,
    pub max_retries: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionConfig {
    #[serde(with = "humantime_serde")]
    pub grace: Duration,
    #[serde(with = "humantime_serde")]
    pub margin: Duration,
    #[serde(with = "humantime_serde")]
    pub retry_delay: Duration,
    pub max_create_attempts: u64,
    #[serde(with = "humantime_serde")]
    pub close_timeout: Duration,
}

impl LockinClientConfig {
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
        let app_config = config
            .try_deserialize()
            .context("Failed to deserialize configuration into Config struct")?;

        Ok(app_config)
    }
}
