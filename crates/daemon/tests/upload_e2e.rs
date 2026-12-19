//! End-to-end upload verification against a self-contained daemon.
//!
//! This test is fully self-contained: it creates its own pool (3 preallocated
//! disk files of 0.5 GiB each), its own auth database, and runs a daemon
//! in-process on a random free port. It then exercises the upload protocol end-to-end:
//!
//!   1. Multi-MiB file (multiple >1 MiB chunks) uploaded in ONE WriteUploadFile
//!      RPC — verifies the raised message-size limit and the single-RPC protocol.
//!   2. A second upload succeeds immediately after — proves no reservation leak.
//!   3. A deliberately failed upload (early stream end) releases its
//!      reservation, so a subsequent upload still works.
//!   4. Read-back verifies data integrity (whole-file hash match).
//!   5. Virtual files (small files packed into a shared container) read back
//!      intact, including a mixed virtual+physical session.
//!   6. Out-of-order virtual writes are rejected (the daemon enforces
//!      write_order).
//!   7. A bulk upload of ~1000 files (256 B .. 3 MiB, exponential size
//!      distribution) uploads and every file reads back byte-for-byte intact.

use anyhow::Result;
use daemon::config::DaemonConfig;
use daemon::pb;
use daemon::pb::auth_service_client::AuthServiceClient;
use daemon::pb::pool_service_client::PoolServiceClient;
use rand::{Rng, RngCore, SeedableRng};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, Endpoint};

/// Number of disks in the test pool (last one is parity).
const NUM_DISKS: usize = 3;
/// Size of each disk file: 256 MiB — above the ~354 MiB the bulk upload
/// writes (usable capacity ≈ 508 superblocks × 1 MiB ≈ 508 MiB).
const DISK_SIZE: u64 = 256 * 1024 * 1024;

// ---------------------------------------------------------------------------
// gRPC helpers
// ---------------------------------------------------------------------------

fn with_session<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(message);
    *request.metadata_mut() = map;
    request
}

/// Wraps a bounded-channel receiver as the WriteUploadFile RPC's message
/// stream (the same lazy mechanism the GUI uses): batched chunk messages are
/// produced on demand, so the client never holds the whole upload in memory.
fn upload_stream(rx: tokio::sync::mpsc::Receiver<pb::WriteUploadFileRequest>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<pb::WriteUploadFileRequest>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

/// Bundles per-entry data (in send order) into WriteUploadFileRequest messages
/// of ~1 MiB each. Chunks cross entry boundaries freely — the daemon processes
/// them in arrival order and enforces virtual write_order itself, so a single
/// message may carry the tail of one file and the head of another (exactly
/// what makes thousands of small files cheap).
fn bundle_messages(session_id: &str, ordered: &[(u32, &[u8])]) -> Vec<pb::WriteUploadFileRequest> {
    const BATCH_BYTES: usize = 1024 * 1024; // ~1 MiB of data per message
    let mut messages: Vec<pb::WriteUploadFileRequest> = Vec::new();
    let mut chunks: Vec<pb::WriteUploadFileChunk> = Vec::new();
    let mut bytes: usize = 0;
    for (entry_index, data) in ordered {
        for piece in data.chunks(1024 * 1024) {
            if !chunks.is_empty() && bytes + piece.len() > BATCH_BYTES {
                messages.push(pb::WriteUploadFileRequest { chunks: std::mem::take(&mut chunks) });
                bytes = 0;
            }
            chunks.push(pb::WriteUploadFileChunk {
                session_id: session_id.to_string(),
                entry_index: *entry_index,
                data: piece.to_vec(),
            });
            bytes += piece.len();
        }
    }
    if !chunks.is_empty() {
        messages.push(pb::WriteUploadFileRequest { chunks });
    }
    messages
}

/// Sends pre-bundled WriteUploadFileRequest messages over one RPC (bounded
/// channel + background thread, the same lazy pattern as the GUI).
fn send_messages(messages: Vec<pb::WriteUploadFileRequest>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<pb::WriteUploadFileRequest>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::WriteUploadFileRequest>(2);
    std::thread::spawn(move || {
        for m in messages {
            if tx.blocking_send(m).is_err() {
                break; // consumer dropped
            }
        }
    });
    upload_stream(rx, token)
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
    let b = begin.into_inner();
    if b.committed {
        anyhow::bail!("zero-byte upload committed at Begin unexpectedly");
    }
    let session_id = b.session_id;

    // Bundle the file's data into ~1 MiB messages and send it in ONE RPC.
    let ordered: Vec<(u32, &[u8])> = vec![(0, &data)];
    let messages = bundle_messages(&session_id, &ordered);
    let resp = pool.write_upload_file(send_messages(messages, token)).await?;
    Ok(resp.into_inner())
}

/// Uploads several files in ONE session and ONE WriteUploadFile RPC,
/// honoring the daemon's write_order: virtual entries (small files) are sent
/// first, in the order the daemon returned (they pack into a shared container
/// stream, so order matters); physical entries follow in declaration order.
/// The daemon commits when the single stream ends with every entry complete.
async fn upload_many(
    pool: &mut PoolServiceClient<Channel>,
    token: &str,
    files: &[(&[&str], Vec<u8>)],
) -> Result<pb::WriteUploadFileResult> {
    let entries: Vec<pb::UploadEntry> = files.iter().map(|(path, data)| pb::UploadEntry {
        path_components: path.iter().map(|s| s.to_string()).collect(),
        file_size: data.len() as u64,
    }).collect();

    // BeginUpload: header message first, then the entry batch.
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries: Vec::new() }).ok();
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    let begin = pool.begin_upload(request).await?;
    let b = begin.into_inner();
    if b.committed {
        anyhow::bail!("multi-file upload committed at Begin unexpectedly");
    }
    let session_id = b.session_id;
    let write_order = b.write_order;

    // Send order: virtual entries (in write_order) first, then physicals.
    let mut order: Vec<usize> = write_order.iter().map(|&i| i as usize).collect();
    for i in 0..files.len() {
        if !order.contains(&i) {
            order.push(i);
        }
    }

    // Bundle ALL entries' data into ~1 MiB messages and send them in ONE RPC —
    // the daemon commits when the stream ends with every entry complete.
    let ordered: Vec<(u32, &[u8])> = order.iter().map(|&idx| (idx as u32, files[idx].1.as_slice())).collect();
    let messages = bundle_messages(&session_id, &ordered);
    let resp = pool.write_upload_file(send_messages(messages, token)).await?;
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
        path_components: path.iter().map(|s| s.to_string()).collect(),
        offset: 0,
        length: 0,
    }, token)).await?;
    let mut stream = resp.into_inner();
    let mut data = Vec::new();
    let mut hash_match = false;
    while let Some(chunk) = stream.message().await? {
        if chunk.r#final {
            hash_match = chunk.whole_file_hash_match;
        } else {
            data.extend_from_slice(&chunk.data);
        }
    }
    Ok(data.len() == expected_len && hash_match)
}

// ---------------------------------------------------------------------------
// Self-contained setup: disk files, pool, auth DB, daemon
// ---------------------------------------------------------------------------

/// Creates `NUM_DISKS` plain preallocated disk files of `DISK_SIZE` bytes each
/// inside `dir`. Plain files (not vdisks) because the parallel upload path
/// opens several independent handle sets per disk — VDisk's instance-local
/// block table is not safe across multiple open handles.
fn create_disks(dir: &Path) -> Vec<PathBuf> {
    (0..NUM_DISKS)
        .map(|i| {
            let path = dir.join(format!("disk{i}"));
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("failed to create disk file");
            file.set_len(DISK_SIZE).expect("failed to size disk file");
            path
        })
        .collect()
}

/// Creates the pool database over the given disk paths.
fn create_pool(db_path: &Path, disk_paths: &[PathBuf]) {
    libsraid::LibSRaid::create(db_path, disk_paths).expect("failed to create pool");
}

/// Initializes the auth database with a root user holding the "*" wildcard
/// (unrestricted). Mirrors setup-root.sh: root user + root group, both with
/// unrestricted permissions, and the membership join row.
fn setup_auth_db(auth_db_path: &Path) {
    let conn = rusqlite::Connection::open(auth_db_path).expect("failed to open auth DB");
    conn.execute_batch(include_str!("../doc/auth_schema.txt"))
        .expect("failed to init auth schema");
    // The argon2id hash of the password "root" (fixed salt, deterministic).
    let root_hash = "$argon2id$v=19$m=19456,t=2,p=4$arAvbB8xedWziHn/iblSSA$p6l0KOI7sdNYvhTAzQDPtWWvZm4MXkATx4dwTJ1bibU";
    conn.execute(
        "INSERT INTO users (username, password_hash, permissions) VALUES ('root', ?1, '*')",
        (root_hash,),
    ).expect("failed to insert root user");
    conn.execute(
        "INSERT INTO groups (name, permissions) VALUES ('root', '*')",
        (),
    ).expect("failed to insert root group");
    conn.execute(
        "INSERT INTO user_groups (user_id, group_id) SELECT u.id, g.id FROM users u, groups g WHERE u.username = 'root' AND g.name = 'root'",
        (),
    ).expect("failed to insert root membership");
}

/// Finds a free TCP port by binding a listener and dropping it.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").expect("failed to bind").local_addr().unwrap().port()
}

/// Spawns the daemon in-process on a random free port, serving the given pool
/// and auth DB. Returns the endpoint URL. The daemon runs until the returned
/// JoinHandle is dropped (the test process exits, killing the task).
fn spawn_daemon(pool_db: &Path, auth_db: &Path) -> (String, tokio::task::JoinHandle<()>) {
    let port = free_port();
    let endpoint = format!("127.0.0.1:{port}");
    let config = DaemonConfig {
        endpoint: endpoint.clone(),
        pool_db_path: pool_db.to_path_buf(),
        auth_db_path: auth_db.to_path_buf(),
        tls_config: None,
        beacon_port: free_port(),
        beacon_interval_seconds: 60,
    };
    let handle = tokio::spawn(async move {
        let _ = daemon::run(config).await;
    });
    (format!("http://{endpoint}"), handle)
}

/// Waits until the daemon accepts connections (up to ~5s).
async fn wait_for_daemon(endpoint: &str) {
    for _ in 0..50 {
        if Endpoint::from_shared(endpoint.to_string()).unwrap().connect().await.is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("daemon did not come up at {endpoint}");
}

// ---------------------------------------------------------------------------
// Exponential size distribution (from poolgen)
// ---------------------------------------------------------------------------

/// Generates numbers in a range such that all bit lengths are represented in
/// the distribution. A uniform distribution predominantly prefers longer bit
/// lengths, which is less useful for testing.
fn generate_exponential_distribution(rng: &mut rand::rngs::StdRng, min: u64, max: u64) -> u64 {
    let base = max as f64 / min as f64;
    let ret = (base.powf(rng.r#gen::<f64>()) * min as f64).round();
    if ret < min as f64 {
        return min;
    }
    if ret > max as f64 {
        return max;
    }
    ret as u64
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Shared setup: creates the pool + auth DB + daemon, returns the endpoint, the
/// pool DB path (for direct DB sanity checks), and the temp dir (kept alive for
/// the duration of the test).
struct TestEnv {
    endpoint: String,
    pool_db: PathBuf,
    _dir: TempDir,
    _daemon: tokio::task::JoinHandle<()>,
}

async fn setup() -> TestEnv {
    let dir = tempfile::tempdir().expect("failed to create temp dir");
    let disk_paths = create_disks(dir.path());
    let pool_db = dir.path().join("pool.db");
    create_pool(&pool_db, &disk_paths);
    let auth_db = dir.path().join("auth.db");
    setup_auth_db(&auth_db);

    let (endpoint, handle) = spawn_daemon(&pool_db, &auth_db);
    wait_for_daemon(&endpoint).await;
    TestEnv { endpoint, pool_db, _dir: dir, _daemon: handle }
}

/// Connects to the daemon and authenticates as root. Returns the pool client,
/// the auth client, and the session token.
async fn connect_and_auth(endpoint: &str) -> Result<(PoolServiceClient<Channel>, AuthServiceClient<Channel>, String)> {
    let channel = Endpoint::from_shared(endpoint.to_string())?.connect().await?;
    let pool = PoolServiceClient::new(channel.clone());
    let mut auth = AuthServiceClient::new(channel);
    let resp = auth.authenticate(pb::AuthenticateRequest {
        username: "root".to_string(),
        password: "root".to_string(),
    }).await?;
    let token = resp.into_inner().token;
    println!("AUTH: ok");
    Ok((pool, auth, token))
}

/// Checks 1-3: a multi-MiB upload (multiple >1 MiB chunks in one RPC), an
/// immediate second upload (no reservation leak), and read-back integrity for
/// both.
async fn check_multi_mib_and_readback(pool: &mut PoolServiceClient<Channel>, token: &str) -> Result<()> {
    // 1. Multi-MiB upload (3 MiB => three >1 MiB chunks in one RPC).
    let big = vec![0xABu8, 0xCD, 0x12, 0x34].repeat(786_432); // exactly 3 MiB
    assert_eq!(big.len(), 3 * 1024 * 1024);
    let r = upload_one(pool, token, &["big.bin"], big.clone()).await?;
    println!("UPLOAD big.bin: received={} complete={} committed={}", r.received_bytes, r.complete, r.committed);
    assert!(r.committed, "3 MiB multi-chunk upload must commit");

    // 2. Immediate second upload — proves no reservation leak from #1.
    let small = vec![0x5Au8; 700_000]; // ~0.67 MiB (single chunk)
    let r2 = upload_one(pool, token, &["small.bin"], small.clone()).await?;
    println!("UPLOAD small.bin: received={} committed={}", r2.received_bytes, r2.committed);
    assert!(r2.committed, "second upload must succeed (no leak)");

    // 3. Read back both and verify integrity (files live at the pool root).
    let ok_big = read_back(pool, token, &["big.bin"], big.len()).await?;
    println!("READ big.bin: hash_match_and_size_ok={}", ok_big);
    assert!(ok_big, "big.bin must read back with matching hash");
    let ok_small = read_back(pool, token, &["small.bin"], small.len()).await?;
    println!("READ small.bin: hash_match_and_size_ok={}", ok_small);
    assert!(ok_small, "small.bin must read back with matching hash");
    Ok(())
}

/// Check 4: a failed upload (early stream end) must release its reservation so
/// a subsequent upload still works.
async fn check_early_end_releases_reservation(pool: &mut PoolServiceClient<Channel>, token: &str) -> Result<()> {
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
    let messages = vec![pb::WriteUploadFileRequest {
        chunks: vec![pb::WriteUploadFileChunk {
            session_id: sid.clone(),
            entry_index: 0,
            data: vec![0u8; 1024], // only 1 KiB of the declared 2 MiB
        }],
    }];
    match pool.write_upload_file(send_messages(messages, token)).await {
        Ok(_) => println!("LEAK-CHECK: early-end unexpectedly succeeded"),
        Err(e) => println!("LEAK-CHECK: early-end failed as expected ({})", e.message()),
    }
    // Now a fresh upload must still be able to reserve superblocks.
    let r3 = upload_one(pool, token, &["after_leak.bin"], vec![0x77u8; 1_500_000]).await?;
    println!("UPLOAD after_leak.bin: committed={}", r3.committed);
    assert!(r3.committed, "upload after a failed one must succeed (reservation released)");
    Ok(())
}

/// Checks 5-6: uploading INTO an existing directory must succeed, but a file
/// whose name collides with an existing directory must be rejected.
async fn check_directory_regressions(pool: &mut PoolServiceClient<Channel>, token: &str) -> Result<()> {
    // 5. Regression: uploading INTO an existing directory used to be rejected.
    let dir_data = vec![0x3Eu8; 409_600];
    let r4 = upload_one(pool, token, &["subdir", "nested.bin"], dir_data.clone()).await?;
    println!("UPLOAD subdir/nested.bin: committed={}", r4.committed);
    assert!(r4.committed, "upload into an existing directory must succeed");
    let ok_nested = read_back(pool, token, &["subdir", "nested.bin"], dir_data.len()).await?;
    println!("READ subdir/nested.bin: hash_match_and_size_ok={}", ok_nested);
    assert!(ok_nested, "file inside existing directory must read back with matching hash");

    // 6. Regression: a file whose name collides with an EXISTING DIRECTORY
    //    must still be rejected.
    match upload_one(pool, token, &["subdir"], vec![0u8; 1024]).await {
        Ok(_) => anyhow::bail!("uploading a file onto an existing directory must be rejected"),
        Err(e) => println!("DIR-COLLISION: rejected as expected ({})", e),
    }
    Ok(())
}

/// Checks 7-8: virtual files (small files packed into a shared container) read
/// back intact, including a mixed virtual+physical session.
async fn check_virtual_files(pool: &mut PoolServiceClient<Channel>, token: &str) -> Result<()> {
    // 7. Virtual files: several small files (< logical superblock) uploaded in
    //    ONE session are packed into a shared container.
    let v1 = vec![0x11u8; 100_000]; // ~98 KiB
    let v2 = vec![0x22u8; 50_000];  // ~49 KiB (smaller => first in write_order)
    let v3 = vec![0x33u8; 200_000]; // ~195 KiB
    let rv = upload_many(pool, token, &[
        (&["virt_a.bin"], v1.clone()),
        (&["virt_b.bin"], v2.clone()),
        (&["virt_c.bin"], v3.clone()),
    ]).await?;
    println!("UPLOAD virtuals: committed={} files={} bytes={}", rv.committed, rv.files_committed, rv.stored_bytes);
    assert!(rv.committed, "virtual multi-file upload must commit");
    assert_eq!(rv.files_committed, 3, "three virtual files committed");
    assert_eq!(rv.stored_bytes, (v1.len() + v2.len() + v3.len()) as u64, "stored bytes = sum of virtual sizes");

    for (name, data) in [("virt_a.bin", &v1), ("virt_b.bin", &v2), ("virt_c.bin", &v3)] {
        let ok = read_back(pool, token, &[name], data.len()).await?;
        println!("READ {}: hash_match_and_size_ok={}", name, ok);
        assert!(ok, "{} must read back with matching hash", name);
    }

    // 8. Mixed session: virtual + physical files together.
    let phys = vec![0x44u8; 2 * 1024 * 1024]; // 2 MiB => physical
    let vx = vec![0x55u8; 60_000];
    let rm = upload_many(pool, token, &[
        (&["mix_phys.bin"], phys.clone()),
        (&["mix_virt.bin"], vx.clone()),
    ]).await?;
    println!("UPLOAD mixed: committed={}", rm.committed);
    assert!(rm.committed, "mixed virtual+physical upload must commit");
    let ok_phys = read_back(pool, token, &["mix_phys.bin"], phys.len()).await?;
    let ok_virt = read_back(pool, token, &["mix_virt.bin"], vx.len()).await?;
    println!("READ mix_phys.bin: {} | mix_virt.bin: {}", ok_phys, ok_virt);
    assert!(ok_phys && ok_virt, "mixed files must read back intact");
    Ok(())
}

/// Check 9: an out-of-order virtual write must be rejected (the daemon enforces
/// write_order).
async fn check_out_of_order_rejected(pool: &mut PoolServiceClient<Channel>, token: &str) -> Result<()> {
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries: Vec::new() }).ok();
        tx.blocking_send(pb::BeginUploadRequest {
            dst_root: Vec::<String>::new(),
            all_or_nothing: 0,
            entries: vec![
                pb::UploadEntry { path_components: vec!["oo_a.bin".to_string()], file_size: 40_000 },
                pb::UploadEntry { path_components: vec!["oo_b.bin".to_string()], file_size: 80_000 },
            ],
        }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    let begin = pool.begin_upload(request).await?;
    let b = begin.into_inner();
    let sid = b.session_id;
    // Send entry 1 (the larger) first, violating the order.
    let messages = vec![pb::WriteUploadFileRequest {
        chunks: vec![pb::WriteUploadFileChunk {
            session_id: sid.clone(),
            entry_index: 1,
            data: vec![0u8; 80_000],
        }],
    }];
    match pool.write_upload_file(send_messages(messages, token)).await {
        Ok(_) => anyhow::bail!("out-of-order virtual write must be rejected"),
        Err(e) => println!("OUT-OF-ORDER: rejected as expected ({})", e.message()),
    }
    Ok(())
}

/// While the pool is being burnt in, every write request must be rejected with
/// FailedPrecondition; reads keep working, and so does everything afterwards.
#[tokio::test]
async fn writes_are_rejected_during_burn_in() -> Result<()> {
    let env = setup().await;
    let (mut pool, _auth, token) = connect_and_auth(&env.endpoint).await?;
    let data = vec![0x11u8; 1_500_000];
    assert!(upload_one(&mut pool, &token, &["file.bin"], data.clone()).await?.committed);

    // Marks the pool as being burnt in, as another process would.
    let db = rusqlite::Connection::open(&env.pool_db)?;
    db.execute("INSERT INTO state (key, value) VALUES ('burn_in_state', 'running')", [])?;

    let path = |name: &str| vec![name.to_string()];
    let rejections = [
        pool.add_file(with_session(pb::AddFileRequest {
            source_path: "/nonexistent".to_string(),
            path_components: path("other.bin"),
            ..Default::default()
        }, &token)).await.map(drop),
        pool.create_directory(with_session(pb::CreateDirectoryRequest { path_components: path("dir") }, &token)).await.map(drop),
        pool.delete_file(with_session(pb::DeleteFileRequest { path_components: path("file.bin") }, &token)).await.map(drop),
        pool.delete_directory(with_session(pb::DeleteDirectoryRequest { path_components: path("dir") }, &token)).await.map(drop),
        pool.scrub(with_session(pb::ScrubRequest { dry_run: false }, &token)).await.map(drop),
    ];
    for (i, result) in rejections.into_iter().enumerate() {
        let status = result.expect_err("write request must be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "request {i}: {status}");
    }
    assert!(upload_one(&mut pool, &token, &["other.bin"], data.clone()).await.is_err());
    assert!(read_back(&mut pool, &token, &["file.bin"], data.len()).await?);

    db.execute("UPDATE state SET value = 'completed' WHERE key = 'burn_in_state'", [])?;
    assert!(upload_one(&mut pool, &token, &["other.bin"], data).await?.committed);
    Ok(())
}

#[tokio::test]
async fn upload_e2e_all_checks() -> Result<()> {
    let env = setup().await;
    let (mut pool, _auth, token) = connect_and_auth(&env.endpoint).await?;

    check_multi_mib_and_readback(&mut pool, &token).await?;
    check_early_end_releases_reservation(&mut pool, &token).await?;
    check_directory_regressions(&mut pool, &token).await?;
    check_virtual_files(&mut pool, &token).await?;
    check_out_of_order_rejected(&mut pool, &token).await?;

    println!("\nALL UPLOAD E2E CHECKS PASSED");
    Ok(())
}

/// Repeats a status request until the job it's about has ended, and evaluates to
/// the final status.
macro_rules! wait_for_job {
    ($pool:expr, $token:expr, $rpc:ident, $request:ident) => {
        loop {
            let status = $pool.$rpc(with_session(pb::$request {}, $token)).await?.into_inner();
            if !matches!(status.state(), pb::JobState::Running | pb::JobState::Cancelling) {
                break status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
}

/// Starts, follows and cancels each kind of background job.
#[tokio::test]
async fn background_jobs() -> Result<()> {
    let env = setup().await;
    let (mut pool, _auth, token) = connect_and_auth(&env.endpoint).await?;
    let data = vec![0x22u8; 1_500_000];
    assert!(upload_one(&mut pool, &token, &["file.bin"], data.clone()).await?.committed);

    let scrub = pool.scrub_status(with_session(pb::ScrubStatusRequest {}, &token)).await?.into_inner();
    assert_eq!(scrub.state(), pb::JobState::NotStarted);
    let response = pool.cancel_scrub(with_session(pb::CancelScrubRequest {}, &token)).await?;
    assert!(!response.into_inner().cancelled);

    pool.scrub(with_session(pb::ScrubRequest { dry_run: true }, &token)).await?;
    let scrub = wait_for_job!(pool, &token, scrub_status, ScrubStatusRequest);
    assert_eq!(scrub.state(), pb::JobState::Completed, "{}", scrub.error);
    assert!(scrub.dry_run);
    assert_eq!(scrub.completed_superblocks, 2);
    assert_eq!(scrub.repairable_or_repaired_blocks, 0);
    assert!(scrub.damaged_files.is_empty());

    // Cancel a burn-in. Until it has stopped, writes and other jobs are refused.
    pool.burn_in(with_session(pb::BurnInRequest {}, &token)).await?;
    let status = pool.scrub(with_session(pb::ScrubRequest { dry_run: true }, &token)).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    let status = pool.burn_in(with_session(pb::BurnInRequest {}, &token)).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    let response = pool.cancel_burn_in(with_session(pb::CancelBurnInRequest {}, &token)).await?;
    assert!(response.into_inner().cancelled);
    let burn_in = wait_for_job!(pool, &token, burn_in_status, BurnInStatusRequest);
    assert_eq!(burn_in.state(), pb::JobState::Cancelled, "{}", burn_in.error);
    assert!(burn_in.completed_superblocks < burn_in.total_superblocks);
    assert!(upload_one(&mut pool, &token, &["after.bin"], data.clone()).await?.committed);

    // What was burnt in is checked in full, the rest only for being readable.
    pool.burn_in_check(with_session(pb::BurnInCheckRequest {}, &token)).await?;
    let check = wait_for_job!(pool, &token, burn_in_check_status, BurnInCheckStatusRequest);
    assert_eq!(check.state(), pb::JobState::Completed, "{}", check.error);
    assert_eq!(check.scanned_superblocks, check.total_superblocks);
    assert!(check.unverified_superblocks > 0);
    assert_eq!(check.degraded_superblocks + check.unreadable_superblocks, 0);
    let response = pool.cancel_burn_in_check(with_session(pb::CancelBurnInCheckRequest {}, &token)).await?;
    assert!(!response.into_inner().cancelled);

    assert!(read_back(&mut pool, &token, &["file.bin"], data.len()).await?);
    assert!(read_back(&mut pool, &token, &["after.bin"], data.len()).await?);
    Ok(())
}

/// Each background job has a permission granting its three RPCs, and another
/// granting only its status. Neither grants anything on the other jobs.
#[tokio::test]
async fn background_job_permissions() -> Result<()> {
    let env = setup().await;
    let (mut pool, mut auth, root) = connect_and_auth(&env.endpoint).await?;
    // Permission, the job it's for, and whether it grants only the status.
    let permissions = [
        ("PoolService/Scrub", 0, false),
        ("PoolService/ScrubStatus", 0, true),
        ("PoolService/BurnIn", 1, false),
        ("PoolService/BurnInStatus", 1, true),
        ("PoolService/BurnInCheck", 2, false),
        ("PoolService/BurnInCheckStatus", 2, true),
    ];
    for (i, (permission, granted, status_only)) in permissions.into_iter().enumerate() {
        let username = format!("user{i}");
        let password = "password".to_string();
        auth.create_user(with_session(pb::CreateUserRequest {
            username: username.clone(),
            password: password.clone(),
        }, &root)).await?;
        auth.set_user_permissions(with_session(pb::SetUserPermissionsRequest {
            username: username.clone(),
            permissions: permission.to_string(),
        }, &root)).await?;
        let token = auth.authenticate(pb::AuthenticateRequest { username, password }).await?.into_inner().token;

        let results = [
            [
                pool.scrub(with_session(pb::ScrubRequest { dry_run: true }, &token)).await.map(drop),
                pool.scrub_status(with_session(pb::ScrubStatusRequest {}, &token)).await.map(drop),
                pool.cancel_scrub(with_session(pb::CancelScrubRequest {}, &token)).await.map(drop),
            ],
            [
                pool.burn_in(with_session(pb::BurnInRequest {}, &token)).await.map(drop),
                pool.burn_in_status(with_session(pb::BurnInStatusRequest {}, &token)).await.map(drop),
                pool.cancel_burn_in(with_session(pb::CancelBurnInRequest {}, &token)).await.map(drop),
            ],
            [
                pool.burn_in_check(with_session(pb::BurnInCheckRequest {}, &token)).await.map(drop),
                pool.burn_in_check_status(with_session(pb::BurnInCheckStatusRequest {}, &token)).await.map(drop),
                pool.cancel_burn_in_check(with_session(pb::CancelBurnInCheckRequest {}, &token)).await.map(drop),
            ],
        ];
        for (job, results) in results.into_iter().enumerate() {
            // In order: start, status, cancel.
            for (rpc, result) in results.into_iter().enumerate() {
                if job == granted && (rpc == 1 || !status_only) {
                    result?;
                } else {
                    let status = result.expect_err("must not be permitted");
                    assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
                }
            }
        }

        // The next user's job can't start until this one has stopped.
        wait_for_job!(pool, &root, scrub_status, ScrubStatusRequest);
        wait_for_job!(pool, &root, burn_in_status, BurnInStatusRequest);
        wait_for_job!(pool, &root, burn_in_check_status, BurnInCheckStatusRequest);
    }
    Ok(())
}

/// Generates `count` files with sizes drawn from an exponential distribution
/// over [min_size, max_size], each filled with deterministic pseudo-random
/// data. Returns `(name, data)` pairs.
fn generate_bulk_files(count: usize, min_size: u64, max_size: u64) -> Vec<(String, Vec<u8>)> {
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x5EED);
    let mut files: Vec<(String, Vec<u8>)> = Vec::with_capacity(count);
    for i in 0..count {
        let size = generate_exponential_distribution(&mut rng, min_size, max_size) as usize;
        let mut data = vec![0u8; size];
        rng.fill_bytes(&mut data);
        files.push((format!("bulk_{:04}.bin", i), data));
    }
    files
}

/// Uploads all `files` in ONE session, honoring the daemon's write_order
/// (virtual entries first, then physicals). Returns the daemon's result for the
/// last entry (which triggers the commit).
async fn upload_bulk_session(
    pool: &mut PoolServiceClient<Channel>,
    token: &str,
    files: &[(String, Vec<u8>)],
) -> Result<pb::WriteUploadFileResult> {
    let entries: Vec<pb::UploadEntry> = files.iter().map(|(name, data)| pb::UploadEntry {
        path_components: vec![name.clone()],
        file_size: data.len() as u64,
    }).collect();

    // BeginUpload: header message first, then the entry batch.
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries: Vec::new() }).ok();
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    let begin = pool.begin_upload(request).await?;
    let b = begin.into_inner();
    assert!(!b.committed, "bulk upload must not commit at Begin");
    let session_id = b.session_id;
    let write_order = b.write_order;

    // Send order: virtual entries (in write_order) first, then physicals.
    let mut order: Vec<usize> = write_order.iter().map(|&i| i as usize).collect();
    for i in 0..files.len() {
        if !order.contains(&i) {
            order.push(i);
        }
    }

    // Bundle ALL entries' data into ~1 MiB messages and send them in ONE RPC —
    // this is the exact pattern that makes thousands of small files cheap: a
    // single gRPC call, as few frames as the bundling allows.
    let ordered: Vec<(u32, &[u8])> = order.iter().map(|&idx| (idx as u32, files[idx].1.as_slice())).collect();
    let messages = bundle_messages(&session_id, &ordered);
    let resp = pool.write_upload_file(send_messages(messages, token)).await?;
    Ok(resp.into_inner())
}

/// Reads every `files` entry back from the pool and asserts byte-for-byte
/// integrity (size + whole-file hash match).
async fn verify_bulk_files(pool: &mut PoolServiceClient<Channel>, token: &str, files: &[(String, Vec<u8>)]) -> Result<()> {
    for (name, data) in files {
        let ok = read_back(pool, token, &[name.as_str()], data.len()).await?;
        assert!(ok, "{} must read back with matching hash", name);
    }
    println!("BULK READ-BACK: all {} files verified intact", files.len());
    Ok(())
}

/// Sanity check: reads the pool DB directly and asserts the `virtual_files`
/// table is not empty — the bulk upload mixes many small files (virtual) with
/// larger ones (physical), so the virtual-file path must have been exercised.
fn assert_virtual_files_populated(pool_db: &Path) {
    let conn = rusqlite::Connection::open(pool_db).expect("failed to open pool DB");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM virtual_files", (), |row| row.get(0))
        .expect("failed to count virtual_files rows");
    assert!(count > 0, "virtual_files table must not be empty after bulk upload (got {count} rows)");
    println!("DB SANITY: virtual_files has {count} rows");
}

/// Bulk upload: ~1000 files with sizes drawn from an exponential distribution
/// over [256 B, 3 MiB]. Uploads them all (honoring write_order), then reads
/// every one back and verifies byte-for-byte integrity.
#[tokio::test]
async fn bulk_upload_1000_files_exponential() -> Result<()> {
    let env = setup().await;
    let (mut pool, _auth, token) = connect_and_auth(&env.endpoint).await?;

    // Generate ~1000 files with exponential sizes in [256 B, 3 MiB].
    const NUM_FILES: usize = 1000;
    const MIN_SIZE: u64 = 256;
    const MAX_SIZE: u64 = 3 * 1024 * 1024;
    let files = generate_bulk_files(NUM_FILES, MIN_SIZE, MAX_SIZE);

    // Upload all files in ONE session (honoring write_order).
    let last = upload_bulk_session(&mut pool, &token, &files).await?;
    println!("BULK UPLOAD: committed={} files={} bytes={}", last.committed, last.files_committed, last.stored_bytes);
    assert!(last.committed, "bulk upload must commit");
    assert_eq!(last.files_committed, NUM_FILES as u64, "all files committed");
    let total_bytes: u64 = files.iter().map(|(_, d)| d.len() as u64).sum();
    assert_eq!(last.stored_bytes, total_bytes, "stored bytes = sum of all file sizes");

    // Sanity check: the virtual_files table must be populated (the bulk upload
    // includes many small files that are stored as virtual slices).
    assert_virtual_files_populated(&env.pool_db);

    // Read every file back and verify byte-for-byte integrity.
    verify_bulk_files(&mut pool, &token, &files).await?;

    Ok(())
}
