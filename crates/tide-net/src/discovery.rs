//! Peer discovery: Tailscale tailnet peer list via the local `tailscale` CLI,
//! plus manual peer addresses. No public trackers, no DHT, no relays.

use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveredPeer {
    pub name: String,
    pub address: String,
    pub online: bool,
    pub source: String,
}

fn ip_to_addr(ip: &str, port: u16) -> Option<String> {
    let ip = ip.trim();
    if ip.is_empty() {
        return None;
    }
    if ip.contains(':') && !ip.starts_with('[') {
        Some(format!("[{ip}]:{port}"))
    } else {
        Some(format!("{ip}:{port}"))
    }
}

fn peer_entries(v: &serde_json::Value, port: u16) -> Vec<DiscoveredPeer> {
    let mut out = Vec::new();
    let Some(peers) = v.get("Peer").and_then(|p| p.as_object()) else {
        return out;
    };
    for (_key, p) in peers {
        let online = p.get("Online").and_then(|b| b.as_bool()).unwrap_or(false);
        let name = p
            .get("HostName")
            .and_then(|s| s.as_str())
            .or_else(|| p.get("DNSName").and_then(|s| s.as_str()))
            .unwrap_or("tailscale-peer")
            .trim_end_matches('.')
            .to_string();
        let ips = p
            .get("TailscaleIPs")
            .and_then(|a| a.as_array())
            .map(|a| a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>())
            .unwrap_or_default();
        // Prefer IPv4 for reachability on typical tailnets.
        let chosen = ips
            .iter()
            .find(|ip| ip.contains('.') && !ip.starts_with("127."))
            .or_else(|| ips.iter().find(|ip| ip.contains(':')));
        if let Some(ip) = chosen {
            if let Some(address) = ip_to_addr(ip, port) {
                out.push(DiscoveredPeer {
                    name,
                    address,
                    online,
                    source: "tailscale".to_string(),
                });
            }
        }
    }
    out
}

/// Parse `tailscale status --json` into discovered peer addresses.
pub fn parse_tailscale_status(json_text: &str, port: u16) -> Vec<DiscoveredPeer> {
    match serde_json::from_str::<serde_json::Value>(json_text) {
        Ok(v) => peer_entries(&v, port),
        Err(_) => Vec::new(),
    }
}

/// This device's own tailnet address (for invite links), if available.
pub fn parse_tailscale_self(json_text: &str, port: u16) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(json_text).ok()?;
    let me = v.get("Self")?;
    let ips = me.get("TailscaleIPs")?.as_array()?;
    let chosen = ips
        .iter()
        .filter_map(|x| x.as_str())
        .find(|ip| ip.contains('.') && !ip.starts_with("127."))
        .or_else(|| {
            ips.iter()
                .filter_map(|x| x.as_str())
                .find(|ip| ip.contains(':'))
        })?;
    ip_to_addr(chosen, port)
}

/// Run `tailscale status --json` with a short timeout.
pub async fn tailscale_status_json() -> std::io::Result<String> {
    let fut = tokio::process::Command::new("tailscale")
        .args(["status", "--json"])
        .output();
    let out = tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "tailscale status timed out")
        })??;
    if !out.status.success() {
        return Err(std::io::Error::other(format!(
            "tailscale status failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).to_string())
}

/// Discover online tailnet peers as `ip:port` addresses.
pub async fn tailscale_peers(port: u16) -> std::io::Result<(Vec<DiscoveredPeer>, Option<String>)> {
    let text = tailscale_status_json().await?;
    Ok((
        parse_tailscale_status(&text, port),
        parse_tailscale_self(&text, port),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"{
      "Self": {"HostName": "nas", "TailscaleIPs": ["100.64.0.2", "fd7a:115c:a1e0::2"], "Online": true},
      "Peer": {
        "node1": {"HostName": "macbook", "DNSName": "macbook.tailnet.ts.net.", "TailscaleIPs": ["100.64.0.3", "fd7a:115c:a1e0::3"], "Online": true},
        "node2": {"HostName": "phone", "TailscaleIPs": ["100.64.0.4"], "Online": false},
        "node3": {"HostName": "v6only", "TailscaleIPs": ["fd7a:115c:a1e0::9"], "Online": true}
      }
    }"#;

    #[test]
    fn parses_tailscale_peers() {
        let peers = parse_tailscale_status(SAMPLE, 7654);
        assert_eq!(peers.len(), 3);
        let mac = peers.iter().find(|p| p.name == "macbook").unwrap();
        assert_eq!(mac.address, "100.64.0.3:7654");
        assert!(mac.online);
        let phone = peers.iter().find(|p| p.name == "phone").unwrap();
        assert!(!phone.online);
        let v6 = peers.iter().find(|p| p.name == "v6only").unwrap();
        assert_eq!(v6.address, "[fd7a:115c:a1e0::9]:7654");
    }

    #[test]
    fn parses_tailscale_self() {
        assert_eq!(
            parse_tailscale_self(SAMPLE, 7654).as_deref(),
            Some("100.64.0.2:7654")
        );
    }

    #[test]
    fn garbage_is_empty() {
        assert!(parse_tailscale_status("not json", 7654).is_empty());
        assert!(parse_tailscale_self("{}", 7654).is_none());
    }
}
