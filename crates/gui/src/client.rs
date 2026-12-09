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
/// batched chunk messages from `rx`. The whole session's data rides in ONE
/// call: each message bundles up to ~1 MiB of chunks (any mix of entries), so
/// thousands of small files cost as few gRPC frames as the client chooses
/// instead of one RPC per file.
pub fn upload_stream(rx: tokio::sync::mpsc::Receiver<daemon::pb::WriteUploadFileRequest>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<daemon::pb::WriteUploadFileRequest>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

/// Uploads an entire session in ONE WriteUploadFile RPC. A background thread
/// reads each entry's file from disk (in the given send order — virtual
/// entries first, per the daemon's write_order) and bundles ≤1 MiB of data
/// into one `WriteUploadFileRequest` message; chunks of different files may
/// share a message, so small files no longer pay one RPC each. The bounded
/// channel (2 messages in flight) keeps client memory ~3 MiB regardless of
/// total size — directories larger than RAM can be uploaded without buffering
/// them whole.
///
/// Live progress: `progress_tx` receives an `Event::UploadProgress` per chunk
/// with the cumulative bytes sent across the batch, so the UI bar tracks the
/// whole upload continuously instead of only when it completes.
pub async fn stream_upload_session(
    pool: &mut daemon::pb::pool_service_client::PoolServiceClient<Channel>,
    session_id: String,
    entries: Vec<(u32, std::path::PathBuf)>,
    token: &str,
    progress_tx: Option<std::sync::mpsc::Sender<crate::messages::Event>>,
) -> Result<daemon::pb::WriteUploadFileResult> {
    let (tx, rx) = tokio::sync::mpsc::channel::<daemon::pb::WriteUploadFileRequest>(2);
    std::thread::spawn(move || {
        use std::io::Read;
        const BATCH_BYTES: usize = 1024 * 1024; // ~1 MiB of data per message
        let mut sent_total: u64 = 0;
        let mut batch: Vec<daemon::pb::WriteUploadFileChunk> = Vec::new();
        let mut batch_bytes: usize = 0;

        for (entry_index, path) in entries {
            let file = match std::fs::File::open(&path) {
                Ok(f) => f,
                Err(e) => {
                    eprintln!("Failed to open {}: {}", path.display(), e);
                    return; // end the stream early (server releases the reservation)
                }
            };
            let mut reader = std::io::BufReader::new(file);
            loop {
                let mut buf = vec![0u8; 1024 * 1024];
                match reader.read(&mut buf) {
                    Ok(0) => break, // EOF for this file
                    Ok(n) => {
                        buf.truncate(n);
                        // If adding this chunk would exceed the batch limit and
                        // we already have data queued, flush first. This keeps
                        // each message ≤ ~1 MiB while bundling many small files
                        // into a single gRPC frame.
                        if !batch.is_empty() && batch_bytes + n > BATCH_BYTES {
                            if tx.blocking_send(daemon::pb::WriteUploadFileRequest {
                                chunks: std::mem::take(&mut batch),
                            }).is_err() {
                                return; // consumer dropped (RPC ended/failed)
                            }
                            batch_bytes = 0;
                        }
                        batch.push(daemon::pb::WriteUploadFileChunk {
                            session_id: session_id.clone(),
                            entry_index,
                            data: buf,
                        });
                        batch_bytes += n;
                        sent_total += n as u64;
                        if let Some(tx) = &progress_tx {
                            tx.send(crate::messages::Event::UploadProgress { bytes_sent: sent_total }).ok();
                        }
                    }
                    Err(_) => return, // read error: end the stream early (server releases)
                }
            }
        }
        // Flush any remaining chunks.
        if !batch.is_empty() {
            let _ = tx.blocking_send(daemon::pb::WriteUploadFileRequest { chunks: batch });
        }
    });

    let resp = pool.write_upload_file(upload_stream(rx, token)).await?;
    Ok(resp.into_inner())
}