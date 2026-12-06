use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::net::UdpSocket;
use tokio::sync::RwLock;

/// A discovered daemon, parsed from a UDP beacon datagram.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredDaemon {
    /// Unique daemon identifier (e.g. "daemon-9000").
    pub daemon_id: String,
    /// TCP endpoint address the daemon listens on (e.g. "0.0.0.0:9000").
    pub endpoint: String,
    /// Optional TLS certificate PEM (if the daemon broadcasts it).
    pub tls_cert_pem: Option<String>,
}

/// The beacon listener holds a UDP socket bound to the beacon port and a map
/// of discovered daemons (dedupe by daemon_id). It runs a loop receiving
/// datagrams, parsing them as DiscoveredDaemon JSON, and storing in the map.
pub struct BeaconListener {
    /// UDP socket bound to the beacon port.
    socket: UdpSocket,
    /// Map of daemon_id -> DiscoveredDaemon. Dedupe: each daemon_id appears once.
    daemons: RwLock<HashMap<String, DiscoveredDaemon>>,
}

impl BeaconListener {
    /// Creates a beacon listener bound to the given UDP port.
    pub async fn new(beacon_port: u16) -> Result<Self> {
        let socket = UdpSocket::bind(format!("0.0.0.0:{}", beacon_port))
            .await
            .with_context(|| format!("Failed to bind UDP socket on port {}", beacon_port))?;

        Ok(Self {
            socket,
            daemons: RwLock::new(HashMap::new()),
        })
    }

    /// Runs the beacon listener loop: receives UDP datagrams, parses them as
    /// DiscoveredDaemon JSON, dedupes by daemon_id, stores in the map.
    /// Stops when the cancel signal is set; returns the discovered daemon list.
    pub async fn run(self, mut cancel: tokio::sync::watch::Receiver<bool>) -> Result<Vec<DiscoveredDaemon>> {
        let mut buf = [0u8; 4096];
        loop {
            // Check cancel signal; if cancelled, return the discovered list.
            if *cancel.borrow_and_update() {
                let daemons = self.daemons.read().await;
                return Ok(daemons.values().cloned().collect());
            }

            match self.socket.recv(&mut buf).await {
                Ok(n) => {
                    // Parse the datagram as JSON DiscoveredDaemon.
                    match serde_json::from_slice::<DiscoveredDaemon>(&buf[..n]) {
                        Ok(dd) => {
                            // Dedupe by daemon_id: insert into map (overwrite same id).
                            let mut daemons = self.daemons.write().await;
                            daemons.insert(dd.daemon_id.clone(), dd);
                        }
                        Err(_) => {
                            // Malformed beacon; ignore.
                        }
                    }
                }
                Err(_) => {
                    // Receive error; continue trying.
                }
            }
        }
    }

    /// Returns the current discovered daemon list (snapshot).
    pub async fn discovered(&self) -> Vec<DiscoveredDaemon> {
        let daemons = self.daemons.read().await;
        daemons.values().cloned().collect()
    }
}