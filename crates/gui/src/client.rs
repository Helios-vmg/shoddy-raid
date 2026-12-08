//! gRPC client wrapper for the GUI. Holds tonic clients to the daemon's
//! PoolService and AuthService, and attaches the session token to every call.

use anyhow::Result;
use daemon::pb::pool_service_client::PoolServiceClient;
use daemon::pb::auth_service_client::AuthServiceClient;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// A connected daemon client. The session token is stored separately and
/// attached to each request via `with_session`. Tonic clients are Clone, so
/// the wrapper is too (cheap handle clone).
#[derive(Clone)]
pub struct DaemonClient {
    pool: PoolServiceClient<Channel>,
    auth: AuthServiceClient<Channel>,
}

impl DaemonClient {
    /// Connects to a daemon endpoint. If the endpoint starts with "https"
    /// (TLS), builds a ClientTlsConfig with the cert PEM as CA; else plaintext.
    pub async fn connect(endpoint: &str, tls_cert_pem: Option<&str>) -> Result<Self> {
        let channel = if endpoint.starts_with("https") {
            let cert_pem = tls_cert_pem
                .ok_or_else(|| anyhow::anyhow!("TLS endpoint requires cert PEM but none provided"))?;
            // Verify the server's identity against the host we actually connect
            // to (not a hardcoded name), so remote daemons verify correctly.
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
            Channel::from_shared(endpoint.to_string())?
                .connect()
                .await?
        };

        Ok(Self {
            pool: PoolServiceClient::new(channel.clone()),
            auth: AuthServiceClient::new(channel),
        })
    }

    pub fn pool(&self) -> PoolServiceClient<Channel> {
        self.pool.clone()
    }

    pub fn auth(&self) -> AuthServiceClient<Channel> {
        self.auth.clone()
    }
}

/// Wraps a message in a Request carrying the session token metadata.
pub fn with_session<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(message);
    *request.metadata_mut() = map;
    request
}

/// Wraps a single chunk into a client-streaming Request carrying the session
/// token metadata. Used to drive the WriteUploadFile RPC (one call per file).
pub fn with_session_stream<T>(message: T, token: &str) -> tonic::Request<tokio_stream::Iter<std::vec::IntoIter<T>>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::iter(vec![message]);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}