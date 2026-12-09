//! End-to-end verification of the new DeleteDirectory RPC against a running daemon.
//!
//! Builds a nested directory tree (via CreateDirectory + the upload protocol),
//! then exercises DeleteDirectory:
//!   1. Deleting a leaf dir removes it and its file; siblings survive.
//!   2. Deleting a parent dir recursively removes everything beneath it.
//!   3. Re-deleting an absent path is idempotent (Ok).
//!   4. Deleting a path that exists as a FILE errors.

use anyhow::Result;
use daemon::pb;
use daemon::pb::auth_service_client::AuthServiceClient;
use daemon::pb::pool_service_client::PoolServiceClient;
use tonic::metadata::MetadataMap;
use tonic::transport::Endpoint;

fn with_session<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(message);
    *request.metadata_mut() = map;
    request
}

/// Uploads `data` to `path` in a fresh session and returns the daemon's result.
async fn upload_one(
    pool: &mut PoolServiceClient<tonic::transport::Channel>,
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
    let session_id = begin.into_inner().session_id;

    // Bundle the file's data into one WriteUploadFileRequest (≤1 MiB chunks)
    // and send it in ONE RPC — the daemon commits when the stream ends.
    let mut chunks = Vec::new();
    for piece in data.chunks(1024 * 1024) {
        chunks.push(pb::WriteUploadFileChunk {
            session_id: session_id.clone(),
            entry_index: 0,
            data: piece.to_vec(),
        });
    }
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::WriteUploadFileRequest>(2);
    std::thread::spawn(move || {
        let _ = tx.blocking_send(pb::WriteUploadFileRequest { chunks });
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    Ok(pool.write_upload_file(request).await?.into_inner())
}

/// Lists a directory and returns the set of entry names.
async fn list_names(
    pool: &mut PoolServiceClient<tonic::transport::Channel>,
    token: &str,
    dir: &[&str],
) -> Result<Vec<String>> {
    let resp = pool.list_directory(with_session(pb::ListDirectoryRequest {
        path_components: dir.iter().map(|s| s.to_string()).collect(),
    }, token)).await?;
    Ok(resp.into_inner().entries.into_iter().map(|e| e.name).collect())
}

#[tokio::main]
async fn main() -> Result<()> {
    let endpoint = std::env::args().nth(1).unwrap_or_else(|| "http://127.0.0.1:9443".to_string());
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

    // Idempotent setup: remove any leftover test tree from a previous run.
    match pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string()],
    }, &token)).await {
        Ok(_) => println!("SETUP: removed pre-existing ddtest"),
        Err(e) if e.code() == tonic::Code::NotFound || e.message().contains("not a directory") => {}
        Err(e) => return Err(anyhow::anyhow!("setup cleanup failed: {}", e.message())),
    }

    // --- Build a fresh nested tree under ddtest/ ---------------------------
    pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["ddtest".to_string()],
    }, &token)).await?;
    pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "keep".to_string()],
    }, &token)).await?;
    pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "drop".to_string(), "deep".to_string()],
    }, &token)).await?;

    let r = upload_one(&mut pool, &token, &["ddtest", "keep", "k.txt"], vec![0x11u8; 4096]).await?;
    assert!(r.committed, "upload ddtest/keep/k.txt must commit");
    let r = upload_one(&mut pool, &token, &["ddtest", "drop", "d.txt"], vec![0x22u8; 4096]).await?;
    assert!(r.committed, "upload ddtest/drop/d.txt must commit");
    let r = upload_one(&mut pool, &token, &["ddtest", "drop", "deep", "x.txt"], vec![0x33u8; 4096]).await?;
    assert!(r.committed, "upload ddtest/drop/deep/x.txt must commit");

    // Sanity: the tree is in place.
    let root = list_names(&mut pool, &token, &["ddtest"]).await?;
    println!("TREE ddtest/: {:?}", root);
    assert!(root.contains(&"keep".to_string()) && root.contains(&"drop".to_string()));

    // --- 1. Delete the leaf dir ddtest/drop/deep ---------------------------
    pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "drop".to_string(), "deep".to_string()],
    }, &token)).await?;
    println!("DELETE ddtest/drop/deep: ok");

    let drop = list_names(&mut pool, &token, &["ddtest", "drop"]).await?;
    assert!(!drop.contains(&"deep".to_string()), "deep must be gone after delete");
    assert!(drop.contains(&"d.txt".to_string()), "sibling d.txt must survive");

    // --- 2. Delete the parent dir ddtest/drop (recursive) ------------------
    pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "drop".to_string()],
    }, &token)).await?;
    println!("DELETE ddtest/drop (recursive): ok");

    let root = list_names(&mut pool, &token, &["ddtest"]).await?;
    assert!(!root.contains(&"drop".to_string()), "drop must be gone after recursive delete");
    assert!(root.contains(&"keep".to_string()), "sibling keep must survive");

    // --- 3. Idempotency: deleting an absent path is Ok ---------------------
    pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "drop".to_string()],
    }, &token)).await?;
    println!("DELETE ddtest/drop (again, absent): ok (idempotent)");

    // --- 4. Deleting a FILE must error -------------------------------------
    let err = pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string(), "keep".to_string(), "k.txt".to_string()],
    }, &token)).await;
    match err {
        Ok(_) => anyhow::bail!("deleting a file as a directory must error"),
        Err(e) => println!("DELETE ddtest/keep/k.txt (a file): errored as expected ({})", e.message()),
    }

    // --- Cleanup: remove the whole test tree -------------------------------
    pool.delete_directory(with_session(pb::DeleteDirectoryRequest {
        path_components: vec!["ddtest".to_string()],
    }, &token)).await?;
    let root = list_names(&mut pool, &token, &[]).await?;
    assert!(!root.contains(&"ddtest".to_string()), "ddtest must be gone after cleanup");

    println!("ALL CHECKS PASSED");
    Ok(())
}
