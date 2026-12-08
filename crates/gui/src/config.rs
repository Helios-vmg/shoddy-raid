//! User configuration: persists small settings (currently just the beacon UDP
//! port) in the user's config directory so they survive GUI restarts.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// The GUI's persisted configuration. Kept as a struct (not loose keys)
/// so future settings can be added without breaking old files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuiConfig {
    /// UDP port the daemon broadcasts its beacon on; the GUI listens here.
    #[serde(default = "default_beacon_port")]
    pub beacon_port: u16,
}

pub fn default_beacon_port() -> u16 {
    9501
}

// Manual Default (not derived) so the fallback port is 9501, not 0.
impl Default for GuiConfig {
    fn default() -> Self {
        GuiConfig {
            beacon_port: default_beacon_port(),
        }
    }
}

/// The config file path in the user's platform config directory, e.g.
/// `~/.config/shoddy-raid/gui.json` on Linux. Returns None if no home dir.
fn config_path() -> Option<std::path::PathBuf> {
    let base = dirs::config_dir()?;
    Some(base.join("shoddy-raid").join("gui.json"))
}

/// Loads the persisted config from the user's config directory. Returns
/// `None` when no config file exists (or no config dir is available), so
/// callers can distinguish "user never set a port" from an explicit value.
pub fn load() -> Option<GuiConfig> {
    let path = config_path()?;
    match std::fs::read_to_string(&path) {
        Ok(s) => Some(serde_json::from_str(&s).unwrap_or_default()),
        Err(_) => None,
    }
}

/// Saves the beacon port (preserving any other persisted fields) to the
/// user config dir, creating parent directories as needed.
pub fn save_beacon_port(port: u16) -> Result<()> {
    let path = config_path()
        .context("No user config directory available")?;
    save_to(&path, port)
}

/// Saves the beacon port at `path`, merging with any existing config so we
/// don't clobber other fields (including ones this version of the GUI
/// doesn't know about).
fn save_to(path: &std::path::Path, port: u16) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create {:?}", parent))?;
    }

    // Merge at the JSON level so unknown fields survive a round-trip.
    let mut obj: serde_json::Value = match std::fs::read_to_string(path) {
        Ok(s) => serde_json::from_str(&s).unwrap_or(serde_json::json!({})),
        Err(_) => serde_json::json!({}),
    };
    if !obj.is_object() {
        obj = serde_json::json!({});
    }
    obj["beacon_port"] = serde_json::json!(port);

    let json = serde_json::to_string_pretty(&obj)
        .context("Failed to serialize GUI config")?;
    std::fs::write(&path, json)
        .with_context(|| format!("Failed to write {:?}", path))?;
    Ok(())
}

/// The directory the config file lives in (for UI display), if any.
pub fn dir_display() -> Option<String> {
    dirs::config_dir().map(|p| p.join("shoddy-raid").display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A unique temp path per test so parallel tests don't collide.
    fn temp_path(name: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("gui-config-test-{}-{}", name, std::process::id()));
        p
    }

    #[test]
    fn default_struct_uses_fallback_port_not_zero() {
        // Regression: a derived Default would give port 0.
        let cfg = GuiConfig::default();
        assert_eq!(cfg.beacon_port, 9501);
    }

    #[test]
    fn corrupt_file_falls_back_to_defaults_on_save() {
        // A corrupt existing file must not break a save; the port is
        // written and the garbage discarded.
        let p = temp_path("corrupt-save");
        std::fs::write(&p, "not json at all").unwrap();
        save_to(&p, 4321).unwrap();
        let raw: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(raw["beacon_port"], 4321);
        std::fs::remove_file(p).ok();
    }

    #[test]
    fn save_then_load_roundtrip() {
        let p = temp_path("roundtrip");
        save_to(&p, 7777).unwrap();
        // Deserialize the written file and check the port round-trips.
        let cfg: GuiConfig = serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(cfg.beacon_port, 7777);
        std::fs::remove_file(p).ok();
    }

    #[test]
    fn save_merges_with_existing_fields() {
        let p = temp_path("merge");
        // Simulate a config written by another tool with an extra field.
        std::fs::write(&p, r#"{"beacon_port": 1234, "other_field": true}"#).unwrap();
        save_to(&p, 5678).unwrap();

        let raw: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(raw["beacon_port"], 5678);
        assert_eq!(raw["other_field"], true, "unknown fields must survive a save");
        std::fs::remove_file(p).ok();
    }

    #[test]
    fn missing_field_deserializes_to_default() {
        // A config file without the beacon_port key must deserialize to
        // the fallback port (not 0), via the serde default.
        let cfg: GuiConfig = serde_json::from_str(r#"{}"#).unwrap();
        assert_eq!(cfg.beacon_port, 9501);
    }
}
