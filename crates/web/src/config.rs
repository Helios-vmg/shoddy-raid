use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// The web server configuration, parsed from a JSON config file.
/// Specifies: beacon port to listen on, optional manual endpoint override,
/// static directory path for frontend files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebConfig {
    /// UDP beacon port the web server listens on (e.g. 9001).
    pub beacon_port: u16,

    /// Optional manual endpoint override: if set, the web server connects to
    /// this endpoint directly instead of relying on beacon discovery.
    pub manual_endpoint_override: Option<String>,

    /// Path to the static directory containing frontend files (index.html, app.js, style.css).
    pub static_dir: PathBuf,
}

impl WebConfig {
    /// Loads the web configuration from a JSON config file.
    pub fn load(config_path: &std::path::Path) -> Result<Self> {
        let content = std::fs::read_to_string(config_path)
            .with_context(|| format!("Failed to read config file {:?}", config_path))?;

        let config: WebConfig = serde_json::from_str(&content)
            .with_context(|| format!("Failed to parse JSON config from {:?}", config_path))?;

        Ok(config)
    }
}