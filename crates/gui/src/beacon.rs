//! UDP beacon discovery: listens for the daemon's broadcast offers (same JSON
//! payload and mechanism as the web UI's beacon listener) and reports each
//! discovered daemon back to the caller over an mpsc channel.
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

/// A running beacon listener: the thread plus a stop flag. Dropping it
/// signals the thread to exit (it checks the flag on every loop pass) and
/// joins it, so no stale listeners accumulate when ports are re-applied.
pub struct Listener {
    handle: Option<std::thread::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join(); // thread exits within one 250 ms read cycle
        }
    }
}

/// Spawns a thread that listens on ALL the given beacon UDP ports (one
/// socket per port) and sends each discovered daemon over `tx`. A UDP
/// socket only receives datagrams sent to its own bound port, so daemons
/// broadcasting on different ports are all covered. The returned handle
/// stops the thread when dropped.
pub fn spawn_listener(
    ports: Vec<u16>,
    tx: std::sync::mpsc::Sender<DiscoveredDaemon>,
) -> Listener {
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop); // one copy for the thread, one kept here
    let handle = std::thread::spawn(move || {
        // One socket per port (a UDP socket only receives datagrams sent
        // to its own bound port).
        let mut sockets: Vec<UdpSocket> = Vec::new();
        for &port in ports.iter() {
            match UdpSocket::bind(format!("0.0.0.0:{}", port)) {
                Ok(s) => {
                    let _ = s.set_read_timeout(Some(Duration::from_millis(250)));
                    sockets.push(s);
                }
                Err(e) => eprintln!("Failed to bind beacon UDP port {}: {}", port, e),
            }
        }
        if sockets.is_empty() {
            return; // nothing to listen on
        }
        let mut buf = [0u8; 4096];
        loop {
            if thread_stop.load(Ordering::SeqCst) {
                return;
            }
            for sock in &sockets {
                // Drain every pending datagram on this socket.
                loop {
                    match sock.recv_from(&mut buf) {
                        Ok((n, src)) => {
                            let raw: serde_json::Value =
                                match serde_json::from_slice(&buf[..n]) {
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
                                Some((_h, p)) if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
                                    let scheme = if tls { "https" } else { "http" };
                                    format!("{}://{}:{}", scheme, src.ip(), p)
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
                        Err(_) => break, // timeout or no more pending datagrams
                    }
                }
            }
        }
    });
    Listener { handle: Some(handle), stop }
}
