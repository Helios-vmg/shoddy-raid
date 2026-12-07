use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::RwLock;

/// A discovered daemon, parsed from a UDP beacon datagram plus the socket's
/// source address (the host the daemon is actually reachable at).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredDaemon {
    /// Unique daemon identifier (e.g. "daemon-9000").
    pub daemon_id: String,
    /// TCP endpoint address the daemon listens on (e.g. "0.0.0.0:9443").
    pub endpoint: String,
    /// Host/IP the beacon datagram was received from — this is the address
    /// a browser should use to reach the daemon (the source IP of the UDP
    /// packet, which is the daemon's own outbound interface).
    #[serde(default)]
    pub daemon_host: Option<String>,
    /// Whether the daemon serves TLS (https) or plaintext (http), so the
    /// front-end can pick the right scheme.
    #[serde(default)]
    pub tls: bool,
    /// Optional TLS certificate PEM (if the daemon broadcasts it).
    pub tls_cert_pem: Option<String>,
}

impl DiscoveredDaemon {
    /// Builds a browser-reachable URL for this daemon.
    ///
    /// The `endpoint` field is the daemon's *listen* address (e.g. "0.0.0.0:9443"),
    /// whose host part is not reachable from other machines. We therefore use the
    /// UDP source IP (`daemon_host`) as the host, the port from `endpoint`, and
    /// pick http/https from the `tls` flag. Returns None if no usable URL can be
    /// built (e.g. endpoint has no numeric port, or no daemon_host was recorded).
    pub fn browser_url(&self) -> Option<String> {
        // endpoint is "host:port" (no scheme), e.g. "0.0.0.0:9443".
        let (_listen_host, port) = self.endpoint.rsplit_once(':')?;
        if !port.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        // The UDP source IP is the daemon's real outbound interface — the only
        // host part that other machines can actually reach. Without it we have
        // no usable URL (the listen host like 0.0.0.0 is not routable).
        let host = self.daemon_host.as_ref()?;
        let scheme = if self.tls { "https" } else { "http" };
        Some(format!("{}://{}:{}", scheme, host, port))
    }
}

/// Shared state between the beacon listener task and the API layer.
pub type DaemonMap = Arc<RwLock<HashMap<String, DiscoveredDaemon>>>;

/// The beacon listener holds a UDP socket bound to the beacon port and writes
/// discovered daemons into shared state (dedupe by daemon_id). It runs a loop
/// receiving datagrams, parsing them as DiscoveredDaemon JSON, and storing in
/// the map. The API layer reads from the same shared map via `discovered()`.
pub struct BeaconListener {
    /// UDP socket bound to the beacon port.
    socket: UdpSocket,
    /// Shared map of daemon_id -> DiscoveredDaemon (dedupe by daemon_id).
    daemons: DaemonMap,
}

impl BeaconListener {
    /// Creates a beacon listener bound to the given UDP port, with fresh shared state.
    pub async fn new(beacon_port: u16) -> Result<Self> {
        let socket = UdpSocket::bind(format!("0.0.0.0:{}", beacon_port))
            .await
            .with_context(|| format!("Failed to bind UDP socket on port {}", beacon_port))?;

        Ok(Self {
            socket,
            daemons: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    /// Returns a handle to the shared daemon map (for the API layer).
    pub fn shared(&self) -> DaemonMap {
        self.daemons.clone()
    }

    /// Runs the beacon listener loop: receives UDP datagrams, parses them as
    /// DiscoveredDaemon JSON, records the source IP, dedupes by daemon_id,
    /// stores in the shared map. Stops when the cancel signal is set or its
    /// sender is dropped. Uses `select!` so a pending receive is interrupted by
    /// cancellation (otherwise the loop would block forever in recv_from).
    pub async fn run(self, mut cancel: tokio::sync::watch::Receiver<bool>) -> Result<()> {
        let mut buf = [0u8; 4096];
        loop {
            // Check cancel signal; if cancelled, stop listening.
            if *cancel.borrow_and_update() {
                return Ok(());
            }

            tokio::select! {
                changed = cancel.changed() => match changed {
                    // Flag updated (e.g. set to true): loop back and re-check it.
                    Ok(_) => continue,
                    // Sender dropped: no one is managing cancellation anymore; stop.
                    Err(_) => return Ok(()),
                },
                recv = self.socket.recv_from(&mut buf) => {
                    match recv {
                        Ok((n, src_addr)) => {
                            // Parse the datagram as JSON DiscoveredDaemon.
                            match serde_json::from_slice::<DiscoveredDaemon>(&buf[..n]) {
                                Ok(mut dd) => {
                                    // Record the source IP of the UDP packet: this is
                                    // the daemon's own outbound interface, i.e. the
                                    // address a browser should use to reach it.
                                    if dd.daemon_host.is_none() {
                                        dd.daemon_host = Some(src_addr.ip().to_string());
                                    }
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
        }
    }

    /// Returns the current discovered daemon list (snapshot from shared state).
    pub async fn discovered(&self) -> Vec<DiscoveredDaemon> {
        let daemons = self.daemons.read().await;
        daemons.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_url_uses_source_ip_port_and_tls_flag() {
        let d = DiscoveredDaemon {
            daemon_id: "daemon-9443".into(),
            endpoint: "0.0.0.0:9443".into(),
            daemon_host: Some("10.0.1.214".into()),
            tls: true,
            tls_cert_pem: None,
        };
        assert_eq!(d.browser_url().as_deref(), Some("https://10.0.1.214:9443"));

        let d = DiscoveredDaemon {
            daemon_id: "daemon-9000".into(),
            endpoint: "0.0.0.0:9000".into(),
            daemon_host: Some("127.0.0.1".into()),
            tls: false,
            tls_cert_pem: None,
        };
        assert_eq!(d.browser_url().as_deref(), Some("http://127.0.0.1:9000"));
    }

    #[test]
    fn browser_url_none_without_host_or_port() {
        // No daemon_host -> no usable URL (listen host 0.0.0.0 is not routable).
        let d = DiscoveredDaemon {
            daemon_id: "x".into(),
            endpoint: "0.0.0.0:9443".into(),
            daemon_host: None,
            tls: false,
            tls_cert_pem: None,
        };
        assert_eq!(d.browser_url(), None);

        // Endpoint without a numeric port -> None.
        let d = DiscoveredDaemon {
            daemon_id: "x".into(),
            endpoint: "noport".into(),
            daemon_host: Some("10.0.0.5".into()),
            tls: false,
            tls_cert_pem: None,
        };
        assert_eq!(d.browser_url(), None);
    }

    #[tokio::test]
    async fn listener_records_source_ip_and_dedupes() {
        let port = 19501u16;
        let listener = BeaconListener::new(port).await.unwrap();
        let map = listener.shared();

        // Run the listener in a task, then send two beacons from localhost.
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(async move { listener.run(cancel_rx).await });

        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = format!("127.0.0.1:{port}");
        // First beacon (plaintext, port 9443).
        let b1 = serde_json::json!({"daemon_id":"d1","endpoint":"0.0.0.0:9443","tls":false});
        sender.send_to(b1.to_string().as_bytes(), &target).await.unwrap();
        // Duplicate daemon_id with a different endpoint (should overwrite).
        let b2 = serde_json::json!({"daemon_id":"d1","endpoint":"0.0.0.0:9443","tls":true});
        sender.send_to(b2.to_string().as_bytes(), &target).await.unwrap();

        // Give the listener a moment to receive both datagrams.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        let daemons = map.read().await;
        assert_eq!(daemons.len(), 1, "dedupe by daemon_id");
        let d = &daemons["d1"];
        assert_eq!(d.daemon_host.as_deref(), Some("127.0.0.1"));
        assert!(d.tls, "second beacon overwrote tls flag");
        assert_eq!(d.browser_url().as_deref(), Some("https://127.0.0.1:9443"));

        // Stop the listener.
        let _ = cancel_tx.send(true);
        let _ = handle.await;
    }
}