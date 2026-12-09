//! End-to-end upload verification against a running daemon.
//!
//! Exercises the exact scenario that previously failed:
//!   1. Multi-MiB file (multiple >1 MiB chunks) uploaded in ONE WriteUploadFile
//!      RPC — verifies the raised message-size limit and the single-RPC protocol.
//!   2. A second upload succeeds immediately after — proves no reservation leak.
//!   3. A deliberately failed upload (early stream end) releases its
//!      reservation, so a subsequent upload still works.
//!   4. Read-back verifies data integrity (whole-file hash match).

use anyhow::Result;
use daemon::pb;
use daemon::pb::auth_service_client::AuthServiceClient;
use daemon::pb::pool_service_client::PoolServiceClient;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, Endpoint};

fn with_session<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(message);
    *request.metadata_mut() = map;
    request
}

/// Wraps a bounded-channel receiver as the WriteUploadFile RPC's message
/// stream (the same lazy mechanism the GUI now uses): chunks are produced on
/// demand, so the client never holds the whole file in memory.
fn upload_stream(rx: tokio::sync::mpsc::Receiver<pb::WriteUploadFileChunk>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<pb::WriteUploadFileChunk>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

/// Splits `data` into ≤1 MiB chunks and uploads it as one entry in a fresh
/// session, returning the daemon's result.
async fn upload_one(
    pool: &mut PoolServiceClient<Channel>,
    token: &str,
    path: &[&str],
    data: Vec<u8>,
) -> Result<pb::WriteUploadFileResult> {
    // BeginUpload is client-streaming: header message (dst_root +
    // all_or_nothing) first, then the entry batches.
    // Clone before moving into the thread (path/data are used later).
    let path_owned: Vec<String> = path.iter().map(|s| s.to_string()).collect();
    let file_size = data.len() as u64;
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest {
            // Empty dst_root => files land at the pool root; path_components is
            // then just the filename, matching how read_back addresses them.
            dst_root: Vec::<String>::new(),
            all_or_nothing: 0,
            entries: Vec::new(),
        }).ok();
        tx.blocking_send(pb::BeginUploadRequest {
            dst_root: Vec::<String>::new(),
            all_or_nothing: 0,
            entries: vec![pb::UploadEntry { path_components: path_owned, file_size }],
        }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    let begin = pool.begin_upload(request).await?;
    let b = begin.into_inner();
    if b.committed {
        anyhow::bail!("zero-byte upload committed at Begin unexpectedly");
    }
    let session_id = b.session_id;

    // Feed ≤1 MiB chunks into a bounded channel from a background thread (the
    // same lazy pattern as the GUI), so this exercises the streaming path.
    const CHUNK: usize = 1024 * 1024;
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::WriteUploadFileChunk>(2);
    std::thread::spawn(move || {
        for piece in data.chunks(CHUNK) {
            if tx.blocking_send(pb::WriteUploadFileChunk {
                session_id: session_id.clone(),
                entry_index: 0,
                data: piece.to_vec(),
            }).is_err() {
                break; // consumer dropped
            }
        }
    });

    let resp = pool.write_upload_file(upload_stream(rx, token)).await?;
    Ok(resp.into_inner())
}

/// Reads a file back from the pool and verifies size + whole-file hash.
async fn read_back(
    pool: &mut PoolServiceClient<Channel>,
    token: &str,
    path: &[&str],
    expected_len: usize,
) -> Result<bool> {
    let resp = pool.read_file(with_session(pb::ReadFileRequest {
        // Full path from the pool root (no dst_root on ReadFileRequest).
        path_components: path.iter().map(|s| s.to_string()).collect(),
    }, token)).await?;
    let mut stream = resp.into_inner();
    let mut data = Vec::new();
    let mut hash_match = false;
    while let Some(chunk) = stream.message().await? {
        if chunk.r#final {
            // Final chunk carries status, not file data.
            hash_match = chunk.whole_file_hash_match;
        } else {
            data.extend_from_slice(&chunk.data);
        }
    }
    Ok(data.len() == expected_len && hash_match)
}

#[tokio::main]
async fn main() -> Result<()> {
    let endpoint = std::env::args().nth(1).unwrap_or_else(|| "http://127.0.0.1:9703".to_string());
    let channel = Endpoint::from_shared(endpoint)?.connect().await?;
    let mut pool = PoolServiceClient::new(channel.clone());
    let mut auth = AuthServiceClient::new(channel);

    // Authenticate as root (holds the "*" wildcard).
    let resp = auth.authenticate(pb::AuthenticateRequest {
        username: "root".to_string(),
        password: "root".to_string(),
    }).await?;
    let token = resp.into_inner().token;
    println!("AUTH: ok");

    // 1. Multi-MiB upload (3 MiB => three >1 MiB chunks in one RPC).
    let big = vec![0xABu8, 0xCD, 0x12, 0x34].repeat(786_432); // exactly 3 MiB
    assert_eq!(big.len(), 3 * 1024 * 1024);
    let r = upload_one(&mut pool, &token, &["big.bin"], big.clone()).await?;
    println!("UPLOAD big.bin: received={} complete={} committed={}", r.received_bytes, r.complete, r.committed);
    assert!(r.committed, "3 MiB multi-chunk upload must commit");

    // 2. Immediate second upload — proves no reservation leak from #1.
    let small = vec![0x5Au8; 700_000]; // ~0.67 MiB (single chunk)
    let r2 = upload_one(&mut pool, &token, &["small.bin"], small.clone()).await?;
    println!("UPLOAD small.bin: received={} committed={}", r2.received_bytes, r2.committed);
    assert!(r2.committed, "second upload must succeed (no leak)");

    // 3. Read back both and verify integrity (files live at the pool root).
    let ok_big = read_back(&mut pool, &token, &["big.bin"], big.len()).await?;
    println!("READ big.bin: hash_match_and_size_ok={}", ok_big);
    assert!(ok_big, "big.bin must read back with matching hash");
    let ok_small = read_back(&mut pool, &token, &["small.bin"], small.len()).await?;
    println!("READ small.bin: hash_match_and_size_ok={}", ok_small);
    assert!(ok_small, "small.bin must read back with matching hash");

    // 4. Failed upload (early stream end) must release its reservation so a
    //    subsequent upload still works — the original bug #2 regression check.
    // BeginUpload is client-streaming: header message first, then the entry.
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries: Vec::new() }).ok();
        tx.blocking_send(pb::BeginUploadRequest {
            dst_root: Vec::<String>::new(),
            all_or_nothing: 0,
            entries: vec![pb::UploadEntry {
                path_components: vec!["leak.bin".to_string()],
                file_size: 2_000_000, // declare 2 MiB...
            }],
        }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    let begin = pool.begin_upload(request).await?;
    let sid = begin.into_inner().session_id;
    // ...but send only a tiny first chunk then end the stream (early end).
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::WriteUploadFileChunk>(2);
    std::thread::spawn(move || {
        let _ = tx.blocking_send(pb::WriteUploadFileChunk {
            session_id: sid.clone(),
            entry_index: 0,
            data: vec![0u8; 1024],
        });
        // sender dropped here => stream ends early (only 1 KiB of 2 MiB)
    });
    match pool.write_upload_file(upload_stream(rx, &token)).await {
        Ok(_) => println!("LEAK-CHECK: early-end unexpectedly succeeded"),
        Err(e) => println!("LEAK-CHECK: early-end failed as expected ({})", e.message()),
    }
    // Now a fresh upload must still be able to reserve superblocks.
    let r3 = upload_one(&mut pool, &token, &["after_leak.bin"], vec![0x77u8; 1_500_000]).await?;
    println!("UPLOAD after_leak.bin: committed={}", r3.committed);
    assert!(r3.committed, "upload after a failed one must succeed (reservation released)");

    // 5. Regression: uploading INTO an existing directory used to be rejected
    //    with "Path ... refers to a directory, not a file". The daemon's
    //    BeginUpload path check must treat an existing directory as a valid
    //    destination prefix and only reject the final component if it exists.
    let dir_data = vec![0x3Eu8; 409_600];
    let r4 = upload_one(&mut pool, &token, &["subdir", "nested.bin"], dir_data.clone()).await?;
    println!("UPLOAD subdir/nested.bin: committed={}", r4.committed);
    assert!(r4.committed, "upload into an existing directory must succeed");
    let ok_nested = read_back(&mut pool, &token, &["subdir", "nested.bin"], dir_data.len()).await?;
    println!("READ subdir/nested.bin: hash_match_and_size_ok={}", ok_nested);
    assert!(ok_nested, "file inside existing directory must read back with matching hash");

    // 6. Regression: a file whose name collides with an EXISTING DIRECTORY
    //    (the final component is a directory) must still be rejected — the
    //    fix for #5 must not silently allow overwriting a directory's slot.
    match upload_one(&mut pool, &token, &["subdir"], vec![0u8; 1024]).await {
        Ok(_) => anyhow::bail!("uploading a file onto an existing directory must be rejected"),
        Err(e) => println!("DIR-COLLISION: rejected as expected ({})", e),
    }

    println!("\nALL UPLOAD E2E CHECKS PASSED");
    Ok(())
}
