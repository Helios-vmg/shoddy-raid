use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// The daemon configuration, parsed from a JSON config file.
/// Specifies: endpoint (TCP address), pool DB path, auth DB path,
/// TLS cert/key paths or generation parameters, UDP beacon settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonConfig {
    /// TCP endpoint address the daemon listens on (e.g. "0.0.0.0:9000").
    pub endpoint: String,

    /// Path to the SQLite pool database (existing pool, open not create).
    pub pool_db_path: PathBuf,

    /// Path to the SQLite auth database (independent DB).
    pub auth_db_path: PathBuf,

    /// TLS configuration: cert and key paths, or generation parameters.
    /// If None, the daemon runs without TLS (plaintext).
    pub tls_config: Option<TlsConfig>,

    /// UDP beacon port the daemon broadcasts on (e.g. 9001).
    pub beacon_port: u16,

    /// Interval in seconds between UDP beacon broadcasts.
    pub beacon_interval_seconds: u64,
}

/// TLS configuration for the daemon's gRPC transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsConfig {
    /// Path to the TLS certificate file (PEM format).
    pub cert_path: Option<PathBuf>,

    /// Path to the TLS private key file (PEM format).
    pub key_path: Option<PathBuf>,

    /// Certificate generation parameters: if cert/key paths are not provided,
    /// the daemon generates self-signed certificates using these parameters.
    pub cert_gen_params: Option<CertGenParams>,
}

/// Parameters for self-signed certificate generation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CertGenParams {
    /// Subject common name for the certificate.
    pub subject_name: String,

    /// Validity duration in days.
    pub validity_days: u32,

    /// Optional path to write the generated certificate (PEM) to, so that
    /// clients can trust it (e.g. use it as a CA root). If None, the cert is
    /// only held in memory.
    pub cert_out_path: Option<PathBuf>,
}

impl DaemonConfig {
    /// Loads the daemon configuration from a JSON config file.
    pub fn load(config_path: &std::path::Path) -> Result<Self> {
        let content = std::fs::read_to_string(config_path)
            .with_context(|| format!("Failed to read config file {:?}", config_path))?;

        let config: DaemonConfig = serde_json::from_str(&content)
            .with_context(|| format!("Failed to parse JSON config from {:?}", config_path))?;

        Ok(config)
    }

    /// Builds the tonic TLS config from the daemon config's TLS settings,
    /// plus the certificate PEM (when TLS is enabled) so it can be broadcast
    /// in the UDP beacon for client discovery. If cert/key paths are provided,
    /// uses them directly; if cert_gen_params are provided and cert/key paths
    /// are not, generates self-signed certificates via the certgen crate.
    pub fn build_tls_config(&self) -> Result<(Option<tonic::transport::ServerTlsConfig>, Option<String>)> {
        match &self.tls_config {
            Some(tls) => {
                // If cert and key paths are provided, read them directly.
                if let (Some(cert_path), Some(key_path)) = (&tls.cert_path, &tls.key_path) {
                    let cert_pem = std::fs::read_to_string(cert_path)
                        .with_context(|| format!("Failed to read TLS cert {:?}", cert_path))?;
                    let key_pem = std::fs::read_to_string(key_path)
                        .with_context(|| format!("Failed to read TLS key {:?}", key_path))?;

                    let identity = tonic::transport::Identity::from_pem(&cert_pem, &key_pem);

                    let tls_config = tonic::transport::ServerTlsConfig::new()
                        .identity(identity);

                    Ok((Some(tls_config), Some(cert_pem)))
                } else if let Some(gen_params) = &tls.cert_gen_params {
                    // Generate self-signed certificates via certgen crate.
                    // Include the daemon's outbound interface IP as a SAN: it
                    // is exactly the address remote clients see as the beacon
                    // source and connect to, so hostname verification against
                    // it must succeed (rustls checks SANs only).
                    let mut extra_sans: Vec<String> = Vec::new();
                    if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") {
                        // UDP connect() selects the egress interface without
                        // sending anything; local_addr() then reveals its IP —
                        // exactly what remote clients see as the beacon source.
                        // A unicast destination is used because connecting to a
                        // broadcast address requires SO_BROADCAST (EPERM).
                        if sock.connect("8.8.8.8:53").is_ok() {
                            if let Ok(addr) = sock.local_addr() {
                                extra_sans.push(addr.ip().to_string());
                            }
                        }
                    }
                    let (cert_pem, key_pem) = certgen::generate_self_signed_cert(
                        &gen_params.subject_name,
                        gen_params.validity_days,
                        &extra_sans,
                    )
                    .with_context(|| "Failed to generate self-signed certificate")?;

                    // Persist the generated cert so clients can trust it.
                    if let Some(cert_out_path) = &gen_params.cert_out_path {
                        std::fs::write(cert_out_path, &cert_pem)
                            .with_context(|| format!("Failed to write generated cert to {:?}", cert_out_path))?;
                    }

                    let identity = tonic::transport::Identity::from_pem(&cert_pem, &key_pem);

                    let tls_config = tonic::transport::ServerTlsConfig::new()
                        .identity(identity);

                    Ok((Some(tls_config), Some(cert_pem)))
                } else {
                    // No TLS config provided at all — plaintext.
                    Ok((None, None))
                }
            }
            None => Ok((None, None)),
        }
    }
}