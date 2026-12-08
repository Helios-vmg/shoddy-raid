use anyhow::Result;
use daemon::pb::pool_service_client::PoolServiceClient;
use daemon::pb::auth_service_client::AuthServiceClient;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// The daemon client holds tonic clients to the daemon's PoolService and
/// AuthService. It connects to a daemon endpoint (discovered via beacon or
/// manual override). TLS config is built from the discovered daemon's cert PEM
/// if TLS is enabled, else plaintext channel.
///
/// tonic generated clients are Clone and Send+Sync, so they are held directly
/// (no interior mutability needed).
pub struct DaemonClient {
    /// PoolService client.
    pool: PoolServiceClient<Channel>,
    /// AuthService client.
    auth: AuthServiceClient<Channel>,
}

impl DaemonClient {
    /// Connects to a daemon endpoint. If the endpoint starts with "https" (TLS),
    /// builds a ClientTlsConfig with the cert PEM as CA; else plaintext channel.
    pub async fn connect(endpoint: &str, tls_cert_pem: Option<&str>) -> Result<Self> {
        let channel = if endpoint.starts_with("https") {
            // TLS: use the cert PEM as CA certificate.
            let cert_pem = tls_cert_pem
                .ok_or_else(|| anyhow::anyhow!("TLS endpoint requires cert PEM but none provided"))?;
            // Verify against the host we actually connect to, not a hardcoded
            // name, so remote daemons verify correctly.
            let domain = endpoint
                .rsplit_once("://")
                .and_then(|(_, rest)| rest.split(':').next())
                .unwrap_or("localhost")
                .to_string();
            let tls = ClientTlsConfig::new()
                .ca_certificate(tonic::transport::Certificate::from_pem(cert_pem))
                .domain_name(domain);
            Endpoint::from_shared(endpoint.to_string())?
                .tls_config(tls)?
                .connect()
                .await?
        } else {
            // Plaintext: channel from shared endpoint.
            Channel::from_shared(endpoint.to_string())?
                .connect()
                .await?
        };

        Ok(Self {
            pool: PoolServiceClient::new(channel.clone()),
            auth: AuthServiceClient::new(channel),
        })
    }

    /// Returns a clone of the PoolService client.
    pub fn pool(&self) -> PoolServiceClient<Channel> {
        self.pool.clone()
    }

    /// Returns a clone of the AuthService client.
    pub fn auth(&self) -> AuthServiceClient<Channel> {
        self.auth.clone()
    }
}