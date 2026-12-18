//! Node configuration and defaults.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::chunker::DEFAULT_CHUNK_SIZE;
use crate::error::{Result, TideError};

pub const DEFAULT_LISTEN: &str = "127.0.0.1:7654";
pub const DEFAULT_API_LISTEN: &str = "127.0.0.1:8787";
pub const DEFAULT_TAILSCALE_PORT: u16 = 7654;

pub fn default_data_dir() -> PathBuf {
    if let Ok(v) = std::env::var("TIDE_DATA_DIR") {
        if !v.trim().is_empty() {
            return PathBuf::from(v);
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
    PathBuf::from(home).join(".tide")
}

/// All security-relevant defaults are safe: bind localhost only, no public
/// ports, cert verification always on, trash through 30 days, invite links
/// expire in 24h and are one-time.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeConfig {
    /// Where identity, DB, chunk store and trash live.
    pub data_dir: PathBuf,
    /// Peer listen address. Use a tailnet IP in production (`100.x.y.z:7654`).
    pub listen: String,
    /// REST API + web dashboard listen address. `None` disables the API.
    pub api_listen: Option<String>,
    /// Address announced in invite links. `None` = derive from listen addr / tailscale.
    pub advertise_addr: Option<String>,
    /// Human readable device name (shown in conflicts: `파일 (충돌 - 기기명).ext`).
    pub device_name: Option<String>,
    /// Fallback peer addresses to dial (`host:port`), used alongside tailscale discovery.
    pub manual_peers: Vec<String>,
    pub chunk_size: usize,
    /// Versions kept per file in history.
    pub history_limit: u32,
    /// Days deleted files stay in the trash before expiry.
    pub trash_retention_days: u32,
    /// Sync loop tick (ms) — how often changes are exchanged with a peer.
    pub sync_tick_ms: u64,
    /// How often known peers are dialed (ms).
    pub dial_interval_ms: u64,
    /// Use the local `tailscale` CLI for peer discovery.
    pub tailscale_discovery: bool,
    /// Port used when mapping tailnet peer IPs to tide addresses.
    pub tailscale_port: u16,
    /// Optional bearer token for the REST API (required if not loopback).
    pub api_token: Option<String>,
    /// Watch folders with OS filesystem notifications.
    pub watch: bool,
    pub connect_timeout_ms: u64,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            listen: DEFAULT_LISTEN.to_string(),
            api_listen: Some(DEFAULT_API_LISTEN.to_string()),
            advertise_addr: None,
            device_name: None,
            manual_peers: Vec::new(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            history_limit: 10,
            trash_retention_days: 30,
            sync_tick_ms: 500,
            dial_interval_ms: 1000,
            tailscale_discovery: true,
            tailscale_port: DEFAULT_TAILSCALE_PORT,
            api_token: None,
            watch: true,
            connect_timeout_ms: 3000,
        }
    }
}

impl NodeConfig {
    pub fn config_path(data_dir: &Path) -> PathBuf {
        data_dir.join("config.json")
    }

    /// Load `config.json` if present, over default values.
    pub fn load(data_dir: &Path) -> Result<Self> {
        let p = Self::config_path(data_dir);
        if !p.exists() {
            return Ok(Self {
                data_dir: data_dir.to_path_buf(),
                ..Self::default()
            });
        }
        let text = std::fs::read_to_string(&p)
            .map_err(|e| TideError::Config(format!("reading {}: {e}", p.display())))?;
        let mut c: NodeConfig = serde_json::from_str(&text)
            .map_err(|e| TideError::Config(format!("parsing {}: {e}", p.display())))?;
        // The CLI data dir wins over whatever is in the file.
        if c.data_dir.as_os_str().is_empty() {
            c.data_dir = data_dir.to_path_buf();
        }
        Ok(c)
    }

    pub fn save(&self) -> Result<()> {
        std::fs::create_dir_all(&self.data_dir)?;
        let p = Self::config_path(&self.data_dir);
        let text = serde_json::to_string_pretty(self)?;
        let tmp = p.with_extension("json.tmp");
        std::fs::write(&tmp, text)?;
        #[cfg(unix)]
        if self.api_token.is_some() {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, &p)?;
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.chunk_size < crate::chunker::MIN_CHUNK_SIZE
            || self.chunk_size > crate::chunker::MAX_CHUNK_SIZE
        {
            return Err(TideError::Config("chunk_size out of range".into()));
        }
        if self.api_listen.is_some() {
            let api = self.api_listen.as_deref().unwrap_or("");
            let host = api.rsplit_once(':').map(|(h, _)| h).unwrap_or(api);
            let loopback =
                host == "127.0.0.1" || host == "localhost" || host == "::1" || host == "[::1]";
            if !loopback && self.api_token.as_deref().unwrap_or("").is_empty() {
                return Err(TideError::Config(
                    "api_listen is not loopback: set api_token (or bind 127.0.0.1)".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_safe() {
        let c = NodeConfig::default();
        assert!(c.listen.starts_with("127.0.0.1:"));
        assert!(c.api_listen.as_deref().unwrap().starts_with("127.0.0.1:"));
        assert!(c.tailscale_discovery);
        assert_eq!(c.history_limit, 10);
        assert_eq!(c.trash_retention_days, 30);
        c.validate().unwrap();
    }

    #[test]
    fn non_loopback_api_requires_token() {
        let mut c = NodeConfig {
            api_listen: Some("0.0.0.0:8787".into()),
            ..Default::default()
        };
        assert!(c.validate().is_err());
        c.api_token = Some("secret".into());
        c.validate().unwrap();
    }
}
