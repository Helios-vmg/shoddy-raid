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

/// Builds a client-streaming Request for the WriteUploadFile RPC that yields
/// chunks from `rx` one at a time. All of an entry's chunks are streamed in ONE
/// call so the server sees the full file in a single stream (its "received ==
/// declared size" check only passes then).
pub fn upload_stream(rx: tokio::sync::mpsc::Receiver<daemon::pb::WriteUploadFileChunk>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<daemon::pb::WriteUploadFileChunk>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

/// Streams `path` to the daemon as ONE WriteUploadFile RPC, reading ≤1 MiB
/// chunks from disk on demand. A background thread feeds a bounded channel (2
/// in flight), so client memory stays ~3 MiB regardless of file size — files
/// larger than RAM can be uploaded without buffering them whole.
///
/// Live progress: `progress_tx` receives an `Event::UploadProgress` per chunk
/// with the cumulative bytes sent for this entry (offset by
/// `entry_offset_bytes`, the sizes of earlier entries in the batch), so a
/// single large file advances the UI bar continuously instead of only when
/// its stream completes.
pub async fn stream_upload_file(
    pool: &mut daemon::pb::pool_service_client::PoolServiceClient<Channel>,
    path: &std::path::Path,
    session_id: String,
    entry_index: u32,
    token: &str,
    progress_tx: Option<std::sync::mpsc::Sender<crate::messages::Event>>,
    entry_offset_bytes: u64,
) -> Result<daemon::pb::WriteUploadFileResult> {
    let file = std::fs::File::open(path)
        .map_err(|e| anyhow::anyhow!("Failed to open {}: {}", path.display(), e))?;

    // Bounded channel: the reader blocks when 2 chunks are queued, so we never
    // hold more than ~3 MiB in memory no matter how large the file is.
    let (tx, rx) = tokio::sync::mpsc::channel::<daemon::pb::WriteUploadFileChunk>(2);
    std::thread::spawn(move || {
        use std::io::Read;
        let mut reader = std::io::BufReader::new(file);
        let mut sent: u64 = 0;
        loop {
            let mut buf = vec![0u8; 1024 * 1024];
            match reader.read(&mut buf) {
                Ok(0) => break, // EOF
                Ok(n) => {
                    buf.truncate(n);
                    if tx.blocking_send(daemon::pb::WriteUploadFileChunk {
                        session_id: session_id.clone(),
                        entry_index,
                        data: buf,
                    }).is_err() {
                        break; // consumer dropped (RPC ended/failed); stop reading
                    }
                    sent += n as u64;
                    if let Some(tx) = &progress_tx {
                        tx.send(crate::messages::Event::UploadProgress { bytes_sent: entry_offset_bytes + sent }).ok();
                    }
                }
                Err(_) => break, // read error: end the stream early (server releases)
            }
        }
    });

    let resp = pool.write_upload_file(upload_stream(rx, token)).await?;
    Ok(resp.into_inner())
}