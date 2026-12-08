//! UDP beacon discovery: listens for the daemon's broadcast offers (same JSON
//! payload and mechanism as the web UI's beacon listener) and reports each
//! discovered daemon back to the UI thread.

use std::net::UdpSocket;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

/// A daemon offer parsed from a beacon datagram plus the UDP source
/// address (the host the daemon is actually reachable at).
#[derive(Debug, Clone)]
pub struct DiscoveredDaemon {
    pub daemon_id: String,
    /// The daemon's listen endpoint (e.g. "0.0.0.0:9443") — only its port
    /// is usable; the host part must come from the UDP source address.
    pub endpoint: String,
    pub tls: bool,
    pub tls_cert_pem: Option<String>,
    /// Ready-to-use URL: scheme from `tls`, host = UDP source IP, port from
    /// `endpoint` (mirrors the web UI's browser_url()).
    pub url: String,
}

/// Spawns a thread that listens on the beacon UDP port and sends each
/// discovered daemon over `tx`. The thread exits when `stop` is set (so a
/// respawned listener can retire the old one) or when the receiver is
/// dropped.
pub fn spawn_listener(
    port: u16,
    tx: std::sync::mpsc::Sender<DiscoveredDaemon>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let socket = match UdpSocket::bind(format!("0.0.0.0:{}", port)) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Failed to bind beacon UDP port {}: {}", port, e);
                return;
            }
        };
        let _ = socket.set_read_timeout(Some(Duration::from_millis(250)));
        let mut buf = [0u8; 4096];
        loop {
            if stop.load(Ordering::SeqCst) {
                return;
            }
            match socket.recv_from(&mut buf) {
                Ok((n, src)) => {
                    let raw: serde_json::Value = match serde_json::from_slice(&buf[..n]) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    let endpoint = match raw.get("endpoint").and_then(|v| v.as_str()) {
                        Some(e) => e.to_string(),
                        None => continue,
                    };
                    let daemon_id = raw
                        .get("daemon_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown")
                        .to_string();
                    let tls = raw.get("tls").and_then(|v| v.as_bool()).unwrap_or(false);
                    let cert_pem = raw
                        .get("tls_cert_pem")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    // Build the reachable URL: host from the UDP source IP,
                    // port from the daemon's listen endpoint, scheme from tls.
                    let url = match endpoint.rsplit_once(':') {
                        Some((_h, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                            let scheme = if tls { "https" } else { "http" };
                            format!("{}://{}:{}", scheme, src.ip(), port)
                        }
                        _ => continue,
                    };
                    let d = DiscoveredDaemon {
                        daemon_id,
                        endpoint,
                        tls,
                        tls_cert_pem: cert_pem,
                        url,
                    };
                    if tx.send(d).is_err() {
                        return;
                    }
                }
                Err(_) => continue, // timeout or transient error; keep listening
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// Grabs a free UDP port by binding to 0.0.0.0:0 and reading back the
    /// assigned port, then releasing it.
    fn free_udp_port() -> u16 {
        let s = UdpSocket::bind("0.0.0.0:0").expect("bind ephemeral");
        s.local_addr().unwrap().port()
    }

    #[test]
    fn listener_discovers_daemon_on_custom_port() {
        let port = free_udp_port();
        let (tx, rx) = std::sync::mpsc::channel::<DiscoveredDaemon>();
        let stop = Arc::new(AtomicBool::new(false));
        spawn_listener(port, tx, std::sync::Arc::clone(&stop));

        // Give the listener thread a moment to finish binding; otherwise
        // the first datagram can be sent before the socket is ready and
        // dropped (ECONNREFUSED), which would flake this test.
        std::thread::sleep(Duration::from_millis(150));

        // Send a beacon offer the way the daemon would (from 127.0.0.1).
        let client = UdpSocket::bind("0.0.0.0:0").expect("bind sender");
        let payload = serde_json::json!({
            "daemon_id": "test-daemon",
            "endpoint": "0.0.0.0:9603",
            "tls": false,
            "tls_cert_pem": null
        })
        .to_string();
        client.send_to(payload.as_bytes(), ("127.0.0.1", port)).expect("send offer");

        // Poll for the listener's report (std mpsc has no recv_timeout).
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        let d = loop {
            if let Ok(d) = rx.try_recv() {
                break d;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for discovered daemon"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(d.daemon_id, "test-daemon");
        assert!(!d.tls);
        assert_eq!(d.url, "http://127.0.0.1:9603", "URL must use source IP + endpoint port");

        stop.store(true, Ordering::SeqCst);
    }
}
